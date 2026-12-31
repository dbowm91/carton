use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use carton_core::{ArtifactId, InstanceId, RunId, SessionId};
use carton_events::{CartonEvent, StoredEvent};
use carton_wire::{ArtifactKind, ArtifactResponse, InstanceResponse, InstanceStatus};
use chrono::{DateTime, Utc};
use serde_json::Value as JsonValue;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use tokio::sync::broadcast;

use crate::events::{clamp_event_list_limit, EventRetention};
use crate::traits::{
    ArtifactRecord, InstanceLivePatch, InstanceRecord, InstanceWriteGuard, NodeRecord, RunRecord,
    SessionRecord, Store, StoreError,
};

const EVENT_BROADCAST_CAPACITY: usize = 256;

pub struct PostgresStore {
    pool: PgPool,
    event_tx: broadcast::Sender<StoredEvent>,
    retention: EventRetention,
    /// Highest event id observed this process (for broadcast subscribers).
    last_event_id: AtomicU64,
}

impl PostgresStore {
    pub async fn connect(
        database_url: &str,
        retention: EventRetention,
    ) -> Result<Self, StoreError> {
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .acquire_timeout(Duration::from_secs(5))
            .connect(database_url)
            .await
            .map_err(|e| StoreError::Internal(format!("postgres connect: {e}")))?;
        sqlx::migrate!("../../migrations")
            .run(&pool)
            .await
            .map_err(|e| StoreError::Internal(format!("migrate: {e}")))?;
        let (event_tx, _) = broadcast::channel(EVENT_BROADCAST_CAPACITY);
        Ok(Self {
            pool,
            event_tx,
            retention,
            last_event_id: AtomicU64::new(0),
        })
    }

    async fn trim_outbox(&self) -> Result<(), StoreError> {
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*)::bigint FROM events_outbox")
            .fetch_one(&self.pool)
            .await
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        let count = count as usize;
        if count <= self.retention.max_count {
            if count > 0 {
                let oldest_at: DateTime<Utc> = sqlx::query_scalar(
                    "SELECT created_at FROM events_outbox ORDER BY id ASC LIMIT 1",
                )
                .fetch_one(&self.pool)
                .await
                .map_err(|e| StoreError::Internal(e.to_string()))?;
                let age = (Utc::now() - oldest_at)
                    .to_std()
                    .unwrap_or(std::time::Duration::ZERO);
                if !self.retention.trim_threshold(count, Some(age)) {
                    return Ok(());
                }
            } else {
                return Ok(());
            }
        }
        loop {
            let row: Option<(i64, DateTime<Utc>)> =
                sqlx::query_as("SELECT id, created_at FROM events_outbox ORDER BY id ASC LIMIT 1")
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(|e| StoreError::Internal(e.to_string()))?;
            let Some((id, created_at)) = row else {
                break;
            };
            let current: i64 = sqlx::query_scalar("SELECT COUNT(*)::bigint FROM events_outbox")
                .fetch_one(&self.pool)
                .await
                .map_err(|e| StoreError::Internal(e.to_string()))?;
            let age = (Utc::now() - created_at)
                .to_std()
                .unwrap_or(std::time::Duration::ZERO);
            if !self.retention.trim_threshold(current as usize, Some(age)) {
                break;
            }
            sqlx::query("DELETE FROM events_outbox WHERE id = $1")
                .bind(id)
                .execute(&self.pool)
                .await
                .map_err(|e| StoreError::Internal(e.to_string()))?;
        }
        Ok(())
    }

    fn broadcast_event(&self, stored: &StoredEvent) {
        let _ = self.event_tx.send(stored.clone());
    }

    async fn trim_outbox_best_effort(&self) {
        if let Err(err) = self.trim_outbox().await {
            tracing::warn!(%err, "event outbox trim failed after append");
        }
    }

    async fn insert_outbox_event(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        event: CartonEvent,
    ) -> Result<StoredEvent, StoreError> {
        let payload =
            serde_json::to_value(&event).map_err(|e| StoreError::Internal(e.to_string()))?;
        let row: (i64,) =
            sqlx::query_as("INSERT INTO events_outbox (payload) VALUES ($1) RETURNING id")
                .bind(payload)
                .fetch_one(&mut **tx)
                .await
                .map_err(|e| StoreError::Internal(e.to_string()))?;
        Ok(StoredEvent {
            id: row.0 as u64,
            payload: event,
        })
    }

    async fn exec_insert_instance(
        &self,
        executor: impl sqlx::Executor<'_, Database = sqlx::Postgres>,
        record: &InstanceRecord,
    ) -> Result<(), StoreError> {
        let i = &record.0;
        sqlx::query(
            r#"
            INSERT INTO instances (
                id, tenant, node_id, status, live, endpoints, health, labels, provider_job_id
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            "#,
        )
        .bind(i.id.as_str())
        .bind(&i.tenant)
        .bind(&i.node_id)
        .bind(instance_status_str(&i.status))
        .bind(i.live)
        .bind(serde_json::to_value(&i.endpoints).map_err(|e| StoreError::Internal(e.to_string()))?)
        .bind(
            i.health
                .as_ref()
                .map(serde_json::to_value)
                .transpose()
                .map_err(|e| StoreError::Internal(e.to_string()))?,
        )
        .bind(serde_json::to_value(&i.labels).map_err(|e| StoreError::Internal(e.to_string()))?)
        .bind(&i.provider_job_id)
        .execute(executor)
        .await
        .map_err(|e| StoreError::Internal(e.to_string()))?;
        Ok(())
    }

    async fn exec_update_instance(
        &self,
        executor: impl sqlx::Executor<'_, Database = sqlx::Postgres>,
        record: &InstanceRecord,
        guard: Option<InstanceWriteGuard>,
    ) -> Result<u64, StoreError> {
        let i = &record.0;
        let (sql, _) = match guard {
            None => (
                r#"
                UPDATE instances SET
                    tenant = $2, node_id = $3, status = $4, live = $5,
                    endpoints = $6, health = $7, labels = $8, provider_job_id = $9
                WHERE id = $1
                "#,
                (),
            ),
            Some(InstanceWriteGuard::NotStopped) => (
                r#"
                UPDATE instances SET
                    tenant = $2, node_id = $3, status = $4, live = $5,
                    endpoints = $6, health = $7, labels = $8, provider_job_id = $9
                WHERE id = $1 AND status <> 'stopped'
                "#,
                (),
            ),
            Some(InstanceWriteGuard::StatusReady) => (
                r#"
                UPDATE instances SET
                    tenant = $2, node_id = $3, status = $4, live = $5,
                    endpoints = $6, health = $7, labels = $8, provider_job_id = $9
                WHERE id = $1 AND status = 'ready'
                "#,
                (),
            ),
        };
        let result = sqlx::query(sql)
            .bind(i.id.as_str())
            .bind(&i.tenant)
            .bind(&i.node_id)
            .bind(instance_status_str(&i.status))
            .bind(i.live)
            .bind(
                serde_json::to_value(&i.endpoints)
                    .map_err(|e| StoreError::Internal(e.to_string()))?,
            )
            .bind(
                i.health
                    .as_ref()
                    .map(serde_json::to_value)
                    .transpose()
                    .map_err(|e| StoreError::Internal(e.to_string()))?,
            )
            .bind(serde_json::to_value(&i.labels).map_err(|e| StoreError::Internal(e.to_string()))?)
            .bind(&i.provider_job_id)
            .execute(executor)
            .await
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        Ok(result.rows_affected())
    }
}

fn instance_status_str(status: &InstanceStatus) -> &'static str {
    match status {
        InstanceStatus::Pending => "pending",
        InstanceStatus::Scheduling => "scheduling",
        InstanceStatus::Starting => "starting",
        InstanceStatus::Ready => "ready",
        InstanceStatus::Failed => "failed",
        InstanceStatus::Stopped => "stopped",
    }
}

fn parse_instance_status(raw: &str) -> Result<InstanceStatus, StoreError> {
    match raw {
        "pending" => Ok(InstanceStatus::Pending),
        "scheduling" => Ok(InstanceStatus::Scheduling),
        "starting" => Ok(InstanceStatus::Starting),
        "ready" => Ok(InstanceStatus::Ready),
        "failed" => Ok(InstanceStatus::Failed),
        "stopped" => Ok(InstanceStatus::Stopped),
        other => Err(StoreError::Internal(format!(
            "unknown instance status {other}"
        ))),
    }
}

fn artifact_kind_str(kind: &ArtifactKind) -> &'static str {
    match kind {
        ArtifactKind::RootfsSnapshot => "rootfs_snapshot",
        ArtifactKind::GuestKernel => "guest_kernel",
        ArtifactKind::OciImage => "oci_image",
        ArtifactKind::WasmModule => "wasm_module",
    }
}

fn parse_artifact_kind(raw: &str) -> Result<ArtifactKind, StoreError> {
    match raw {
        "rootfs_snapshot" => Ok(ArtifactKind::RootfsSnapshot),
        "guest_kernel" => Ok(ArtifactKind::GuestKernel),
        "oci_image" => Ok(ArtifactKind::OciImage),
        "wasm_module" => Ok(ArtifactKind::WasmModule),
        other => Err(StoreError::Internal(format!(
            "unknown artifact kind {other}"
        ))),
    }
}

struct InstanceRow {
    id: String,
    tenant: String,
    node_id: Option<String>,
    status: String,
    live: bool,
    endpoints: JsonValue,
    health: Option<JsonValue>,
    labels: JsonValue,
    provider_job_id: Option<String>,
}

fn row_to_instance(row: InstanceRow) -> Result<InstanceRecord, StoreError> {
    let instance_id = InstanceId::parse(&row.id).ok_or_else(|| {
        StoreError::Internal(format!("invalid instance id in database: {}", row.id))
    })?;
    Ok(InstanceRecord(InstanceResponse {
        id: instance_id,
        tenant: row.tenant,
        node_id: row.node_id,
        status: parse_instance_status(&row.status)?,
        live: row.live,
        endpoints: serde_json::from_value(row.endpoints)
            .map_err(|e| StoreError::Internal(e.to_string()))?,
        health: row
            .health
            .map(serde_json::from_value)
            .transpose()
            .map_err(|e| StoreError::Internal(e.to_string()))?,
        labels: serde_json::from_value(row.labels)
            .map_err(|e| StoreError::Internal(e.to_string()))?,
        provider_job_id: row.provider_job_id,
    }))
}

#[async_trait]
impl Store for PostgresStore {
    fn subscribe_events(&self) -> broadcast::Receiver<StoredEvent> {
        self.event_tx.subscribe()
    }

    async fn insert_artifact(&self, record: ArtifactRecord) -> Result<(), StoreError> {
        let a = &record.0;
        sqlx::query(
            r#"
            INSERT INTO artifacts (id, kind, digest, replication_status, source)
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT (id) DO UPDATE SET
                kind = EXCLUDED.kind,
                digest = EXCLUDED.digest,
                replication_status = EXCLUDED.replication_status,
                source = EXCLUDED.source
            "#,
        )
        .bind(a.id.as_str())
        .bind(artifact_kind_str(&a.kind))
        .bind(&a.digest)
        .bind(&a.replication_status)
        .bind(&a.source)
        .execute(&self.pool)
        .await
        .map_err(|e| StoreError::Internal(e.to_string()))?;
        Ok(())
    }

    async fn get_artifact(&self, id: &ArtifactId) -> Result<ArtifactRecord, StoreError> {
        let row: Option<(String, String, String, JsonValue)> = sqlx::query_as(
            "SELECT kind, digest, replication_status, source FROM artifacts WHERE id = $1",
        )
        .bind(id.as_str())
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| StoreError::Internal(e.to_string()))?;
        let Some((kind, digest, replication_status, source)) = row else {
            return Err(StoreError::NotFound);
        };
        Ok(ArtifactRecord(ArtifactResponse {
            id: id.clone(),
            kind: parse_artifact_kind(&kind)?,
            digest,
            replication_status,
            source,
        }))
    }

    async fn insert_instance(&self, record: InstanceRecord) -> Result<(), StoreError> {
        self.exec_insert_instance(&self.pool, &record).await
    }

    async fn get_instance(&self, id: &InstanceId) -> Result<InstanceRecord, StoreError> {
        let row: Option<(
            String,
            String,
            Option<String>,
            String,
            bool,
            JsonValue,
            Option<JsonValue>,
            JsonValue,
            Option<String>,
        )> = sqlx::query_as(
            r#"
            SELECT id, tenant, node_id, status, live, endpoints, health, labels, provider_job_id
            FROM instances WHERE id = $1
            "#,
        )
        .bind(id.as_str())
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| StoreError::Internal(e.to_string()))?;
        let Some((id, tenant, node_id, status, live, endpoints, health, labels, provider_job_id)) =
            row
        else {
            return Err(StoreError::NotFound);
        };
        row_to_instance(InstanceRow {
            id,
            tenant,
            node_id,
            status,
            live,
            endpoints,
            health,
            labels,
            provider_job_id,
        })
    }

    async fn update_instance(&self, record: InstanceRecord) -> Result<(), StoreError> {
        let i = &record.0;
        let result = sqlx::query(
            r#"
            UPDATE instances SET
                tenant = $2,
                node_id = $3,
                status = $4,
                live = $5,
                endpoints = $6,
                health = $7,
                labels = $8,
                provider_job_id = $9
            WHERE id = $1
            "#,
        )
        .bind(i.id.as_str())
        .bind(&i.tenant)
        .bind(&i.node_id)
        .bind(instance_status_str(&i.status))
        .bind(i.live)
        .bind(serde_json::to_value(&i.endpoints).map_err(|e| StoreError::Internal(e.to_string()))?)
        .bind(
            i.health
                .as_ref()
                .map(serde_json::to_value)
                .transpose()
                .map_err(|e| StoreError::Internal(e.to_string()))?,
        )
        .bind(serde_json::to_value(&i.labels).map_err(|e| StoreError::Internal(e.to_string()))?)
        .bind(&i.provider_job_id)
        .execute(&self.pool)
        .await
        .map_err(|e| StoreError::Internal(e.to_string()))?;
        if result.rows_affected() == 0 {
            return Err(StoreError::NotFound);
        }
        Ok(())
    }

    async fn insert_instance_with_event(
        &self,
        record: InstanceRecord,
        event: Option<CartonEvent>,
    ) -> Result<Option<StoredEvent>, StoreError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        self.exec_insert_instance(&mut *tx, &record).await?;
        let stored = match event {
            Some(e) => Some(self.insert_outbox_event(&mut tx, e).await?),
            None => None,
        };
        tx.commit()
            .await
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        if let Some(ref s) = stored {
            self.last_event_id.store(s.id, Ordering::SeqCst);
            self.broadcast_event(s);
            self.trim_outbox_best_effort().await;
        }
        Ok(stored)
    }

    async fn replace_instance_guarded(
        &self,
        guard: InstanceWriteGuard,
        record: InstanceRecord,
        event: Option<CartonEvent>,
    ) -> Result<Option<StoredEvent>, StoreError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        let affected = self
            .exec_update_instance(&mut *tx, &record, Some(guard))
            .await?;
        if affected == 0 {
            let exists: Option<i32> = sqlx::query_scalar("SELECT 1 FROM instances WHERE id = $1")
                .bind(record.0.id.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| StoreError::Internal(e.to_string()))?;
            if exists.is_none() {
                return Err(StoreError::NotFound);
            }
            return Err(StoreError::Conflict(
                "instance lifecycle guard rejected update".into(),
            ));
        }
        let stored = match event {
            Some(e) => Some(self.insert_outbox_event(&mut tx, e).await?),
            None => None,
        };
        tx.commit()
            .await
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        if let Some(ref s) = stored {
            self.last_event_id.store(s.id, Ordering::SeqCst);
            self.broadcast_event(s);
            self.trim_outbox_best_effort().await;
        }
        Ok(stored)
    }

    async fn patch_instance_live(
        &self,
        patch: InstanceLivePatch,
        event: Option<CartonEvent>,
    ) -> Result<InstanceRecord, StoreError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        let row: Option<(
            String,
            String,
            Option<String>,
            String,
            bool,
            JsonValue,
            Option<JsonValue>,
            JsonValue,
            Option<String>,
        )> = sqlx::query_as(
            r#"
            UPDATE instances SET live = $2
            WHERE id = $1 AND status = 'ready'
            RETURNING id, tenant, node_id, status, live, endpoints, health, labels, provider_job_id
            "#,
        )
        .bind(patch.instance_id.as_str())
        .bind(patch.live)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| StoreError::Internal(e.to_string()))?;
        let Some((id, tenant, node_id, status, live, endpoints, health, labels, provider_job_id)) =
            row
        else {
            return Err(StoreError::Conflict(
                "live patch requires ready status".into(),
            ));
        };
        let record = row_to_instance(InstanceRow {
            id,
            tenant,
            node_id,
            status,
            live,
            endpoints,
            health,
            labels,
            provider_job_id,
        })?;
        if patch.live {
            if let Some(e) = event {
                let stored = self.insert_outbox_event(&mut tx, e).await?;
                tx.commit()
                    .await
                    .map_err(|e| StoreError::Internal(e.to_string()))?;
                self.last_event_id.store(stored.id, Ordering::SeqCst);
                self.broadcast_event(&stored);
                self.trim_outbox_best_effort().await;
                return Ok(record);
            }
        }
        tx.commit()
            .await
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        Ok(record)
    }

    async fn stop_instance_row(
        &self,
        id: &InstanceId,
        event: Option<CartonEvent>,
    ) -> Result<Option<InstanceRecord>, StoreError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        let row: Option<(
            String,
            String,
            Option<String>,
            String,
            bool,
            JsonValue,
            Option<JsonValue>,
            JsonValue,
            Option<String>,
        )> = sqlx::query_as(
            r#"
            UPDATE instances SET status = 'stopped', live = false
            WHERE id = $1 AND status <> 'stopped'
            RETURNING id, tenant, node_id, status, live, endpoints, health, labels, provider_job_id
            "#,
        )
        .bind(id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| StoreError::Internal(e.to_string()))?;
        let Some((id, tenant, node_id, status, live, endpoints, health, labels, provider_job_id)) =
            row
        else {
            tx.commit()
                .await
                .map_err(|e| StoreError::Internal(e.to_string()))?;
            return Ok(None);
        };
        let record = row_to_instance(InstanceRow {
            id,
            tenant,
            node_id,
            status,
            live,
            endpoints,
            health,
            labels,
            provider_job_id,
        })?;
        let stored = match event {
            Some(e) => Some(self.insert_outbox_event(&mut tx, e).await?),
            None => None,
        };
        tx.commit()
            .await
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        if let Some(ref s) = stored {
            self.last_event_id.store(s.id, Ordering::SeqCst);
            self.broadcast_event(s);
            self.trim_outbox_best_effort().await;
        }
        Ok(Some(record))
    }

    async fn delete_instance_row(
        &self,
        id: &InstanceId,
        event: CartonEvent,
    ) -> Result<(), StoreError> {
        use crate::traits::INSTANCE_DELETED_LABEL;

        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        let row: Option<(JsonValue,)> = sqlx::query_as(
            r#"
            SELECT labels FROM instances WHERE id = $1 FOR UPDATE
            "#,
        )
        .bind(id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| StoreError::Internal(e.to_string()))?;
        let Some((labels,)) = row else {
            return Err(StoreError::NotFound);
        };
        if labels.get(INSTANCE_DELETED_LABEL).and_then(|v| v.as_str()) == Some("true") {
            tx.commit()
                .await
                .map_err(|e| StoreError::Internal(e.to_string()))?;
            return Ok(());
        }
        let affected = sqlx::query(
            r#"
            UPDATE instances
            SET status = 'stopped', live = false,
                labels = labels || jsonb_build_object($2::text, 'true')
            WHERE id = $1
            "#,
        )
        .bind(id.as_str())
        .bind(INSTANCE_DELETED_LABEL)
        .execute(&mut *tx)
        .await
        .map_err(|e| StoreError::Internal(e.to_string()))?
        .rows_affected();
        if affected == 0 {
            return Err(StoreError::Internal("delete update affected 0 rows".into()));
        }
        let stored = self.insert_outbox_event(&mut tx, event).await?;
        tx.commit()
            .await
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        self.last_event_id.store(stored.id, Ordering::SeqCst);
        self.broadcast_event(&stored);
        self.trim_outbox_best_effort().await;
        Ok(())
    }

    async fn list_instances(&self) -> Result<Vec<InstanceRecord>, StoreError> {
        let rows: Vec<(
            String,
            String,
            Option<String>,
            String,
            bool,
            JsonValue,
            Option<JsonValue>,
            JsonValue,
            Option<String>,
        )> = sqlx::query_as(
            r#"
            SELECT id, tenant, node_id, status, live, endpoints, health, labels, provider_job_id
            FROM instances ORDER BY id
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(|e| StoreError::Internal(e.to_string()))?;
        rows.into_iter()
            .map(
                |(
                    id,
                    tenant,
                    node_id,
                    status,
                    live,
                    endpoints,
                    health,
                    labels,
                    provider_job_id,
                )| {
                    row_to_instance(InstanceRow {
                        id,
                        tenant,
                        node_id,
                        status,
                        live,
                        endpoints,
                        health,
                        labels,
                        provider_job_id,
                    })
                },
            )
            .collect()
    }

    async fn count_instances_for_tenant(&self, tenant: &str) -> Result<u32, StoreError> {
        let count: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)::bigint FROM instances
            WHERE tenant = $1 AND status NOT IN ('failed', 'stopped')
            "#,
        )
        .bind(tenant)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| StoreError::Internal(e.to_string()))?;
        Ok(count as u32)
    }

    async fn insert_run(&self, record: RunRecord) -> Result<(), StoreError> {
        let body =
            serde_json::to_value(&record.0).map_err(|e| StoreError::Internal(e.to_string()))?;
        sqlx::query("INSERT INTO runs (id, body) VALUES ($1, $2)")
            .bind(record.0.id.as_str())
            .bind(body)
            .execute(&self.pool)
            .await
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        Ok(())
    }

    async fn get_run(&self, id: &RunId) -> Result<RunRecord, StoreError> {
        let body: Option<JsonValue> = sqlx::query_scalar("SELECT body FROM runs WHERE id = $1")
            .bind(id.as_str())
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        let Some(body) = body else {
            return Err(StoreError::NotFound);
        };
        Ok(RunRecord(
            serde_json::from_value(body).map_err(|e| StoreError::Internal(e.to_string()))?,
        ))
    }

    async fn insert_session(&self, record: SessionRecord) -> Result<(), StoreError> {
        let body =
            serde_json::to_value(&record.0).map_err(|e| StoreError::Internal(e.to_string()))?;
        sqlx::query("INSERT INTO sessions (id, body) VALUES ($1, $2)")
            .bind(record.0.id.as_str())
            .bind(body)
            .execute(&self.pool)
            .await
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        Ok(())
    }

    async fn get_session(&self, id: &SessionId) -> Result<SessionRecord, StoreError> {
        let body: Option<JsonValue> = sqlx::query_scalar("SELECT body FROM sessions WHERE id = $1")
            .bind(id.as_str())
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        let Some(body) = body else {
            return Err(StoreError::NotFound);
        };
        Ok(SessionRecord(
            serde_json::from_value(body).map_err(|e| StoreError::Internal(e.to_string()))?,
        ))
    }

    async fn delete_session(&self, id: &SessionId) -> Result<(), StoreError> {
        let result = sqlx::query("DELETE FROM sessions WHERE id = $1")
            .bind(id.as_str())
            .execute(&self.pool)
            .await
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        if result.rows_affected() == 0 {
            return Err(StoreError::NotFound);
        }
        Ok(())
    }

    async fn upsert_node(&self, node: NodeRecord) -> Result<(), StoreError> {
        sqlx::query(
            r#"
            INSERT INTO nodes (
                host_id, kvm, vcpu_free, mem_mb_free, instances_running,
                schedulable, last_seen, token_hash
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            ON CONFLICT (host_id) DO UPDATE SET
                kvm = EXCLUDED.kvm,
                vcpu_free = EXCLUDED.vcpu_free,
                mem_mb_free = EXCLUDED.mem_mb_free,
                instances_running = EXCLUDED.instances_running,
                schedulable = EXCLUDED.schedulable,
                last_seen = EXCLUDED.last_seen,
                token_hash = COALESCE(EXCLUDED.token_hash, nodes.token_hash)
            "#,
        )
        .bind(&node.host_id)
        .bind(node.kvm)
        .bind(node.vcpu_free as i32)
        .bind(node.mem_mb_free as i32)
        .bind(node.instances_running as i32)
        .bind(node.schedulable)
        .bind(node.last_seen)
        .bind(&node.token_hash)
        .execute(&self.pool)
        .await
        .map_err(|e| StoreError::Internal(e.to_string()))?;
        Ok(())
    }

    async fn get_node(&self, host_id: &str) -> Result<NodeRecord, StoreError> {
        let row: Option<(bool, i32, i32, i32, bool, DateTime<Utc>, Option<String>)> = sqlx::query_as(
            r#"
            SELECT kvm, vcpu_free, mem_mb_free, instances_running, schedulable, last_seen, token_hash
            FROM nodes WHERE host_id = $1
            "#,
        )
        .bind(host_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| StoreError::Internal(e.to_string()))?;
        let Some((
            kvm,
            vcpu_free,
            mem_mb_free,
            instances_running,
            schedulable,
            last_seen,
            token_hash,
        )) = row
        else {
            return Err(StoreError::NotFound);
        };
        Ok(NodeRecord {
            host_id: host_id.to_string(),
            kvm,
            vcpu_free: vcpu_free as u32,
            mem_mb_free: mem_mb_free as u32,
            instances_running: instances_running as u32,
            schedulable,
            last_seen,
            token_hash,
        })
    }

    async fn list_nodes(&self) -> Result<Vec<NodeRecord>, StoreError> {
        let rows: Vec<(
            String,
            bool,
            i32,
            i32,
            i32,
            bool,
            DateTime<Utc>,
            Option<String>,
        )> = sqlx::query_as(
            r#"
                SELECT host_id, kvm, vcpu_free, mem_mb_free, instances_running,
                       schedulable, last_seen, token_hash
                FROM nodes ORDER BY host_id
                "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(|e| StoreError::Internal(e.to_string()))?;
        Ok(rows
            .into_iter()
            .map(
                |(
                    host_id,
                    kvm,
                    vcpu_free,
                    mem_mb_free,
                    instances_running,
                    schedulable,
                    last_seen,
                    token_hash,
                )| {
                    NodeRecord {
                        host_id,
                        kvm,
                        vcpu_free: vcpu_free as u32,
                        mem_mb_free: mem_mb_free as u32,
                        instances_running: instances_running as u32,
                        schedulable,
                        last_seen,
                        token_hash,
                    }
                },
            )
            .collect())
    }

    async fn append_event(&self, event: CartonEvent) -> Result<StoredEvent, StoreError> {
        let payload =
            serde_json::to_value(&event).map_err(|e| StoreError::Internal(e.to_string()))?;
        let row: (i64,) =
            sqlx::query_as("INSERT INTO events_outbox (payload) VALUES ($1) RETURNING id")
                .bind(payload)
                .fetch_one(&self.pool)
                .await
                .map_err(|e| StoreError::Internal(e.to_string()))?;
        let id = row.0 as u64;
        self.last_event_id.store(id, Ordering::SeqCst);
        let stored = StoredEvent { id, payload: event };
        self.broadcast_event(&stored);
        self.trim_outbox_best_effort().await;
        Ok(stored)
    }

    async fn list_events_after(
        &self,
        after_id: Option<u64>,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, StoreError> {
        let after = after_id.unwrap_or(0) as i64;
        let limit = i64::try_from(clamp_event_list_limit(limit)).unwrap_or(i64::MAX);
        let rows: Vec<(i64, JsonValue)> = sqlx::query_as(
            r#"
            SELECT id, payload FROM events_outbox
            WHERE id > $1
            ORDER BY id ASC
            LIMIT $2
            "#,
        )
        .bind(after)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| StoreError::Internal(e.to_string()))?;
        rows.into_iter()
            .map(|(id, payload)| {
                let payload: CartonEvent = serde_json::from_value(payload)
                    .map_err(|e| StoreError::Internal(e.to_string()))?;
                Ok(StoredEvent {
                    id: id as u64,
                    payload,
                })
            })
            .collect()
    }
}

pub type SharedStore = Arc<dyn Store>;

pub async fn open_postgres(
    database_url: &str,
    retention: EventRetention,
) -> Result<SharedStore, StoreError> {
    let store = PostgresStore::connect(database_url, retention).await?;
    Ok(Arc::new(store))
}
