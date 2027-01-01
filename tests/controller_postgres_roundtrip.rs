//! Postgres integration tests. CI sets `DATABASE_URL` to the workflow service.

use std::time::Duration;

use carton_core::{ArtifactId, InstanceId};
use carton_events::CartonEvent;
use carton_store::{
    open_postgres, ArtifactRecord, EventRetention, InstanceLivePatch, InstanceRecord,
    InstanceWriteGuard, NodeRecord, EVENT_LIST_PAGE_SIZE,
};
use carton_wire::{
    ArtifactKind, ArtifactResponse, CreateInstanceRequest, InstanceNetwork, InstanceResources,
    InstanceResponse, InstanceStatus, ProviderRef,
};
use chrono::Utc;
use std::collections::BTreeMap;

struct IsolatedPostgres {
    store: carton_store::SharedStore,
    url: String,
    schema: String,
    base_url: String,
}

async fn open_isolated_postgres(retention: EventRetention) -> Result<IsolatedPostgres, ()> {
    let base = std::env::var("DATABASE_URL").map_err(|_| ())?;
    let schema = format!("carton_t_{}", uuid::Uuid::new_v4().simple());
    let admin = sqlx::PgPool::connect(&base)
        .await
        .map_err(|e| panic!("postgres admin connect failed: {e}"))?;
    sqlx::query(&format!(r#"CREATE SCHEMA IF NOT EXISTS "{schema}""#))
        .execute(&admin)
        .await
        .map_err(|e| panic!("create schema failed: {e}"))?;
    drop(admin);
    let mut url =
        url::Url::parse(&base).expect("DATABASE_URL must be a valid postgres connection URL");
    url.set_query(None);
    url.query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    let url = url.to_string();
    let store = open_postgres(&url, retention)
        .await
        .map_err(|e| panic!("open postgres failed: {e}"))?;
    Ok(IsolatedPostgres {
        store,
        url,
        schema,
        base_url: base,
    })
}

async fn drop_isolated_postgres(pg: &IsolatedPostgres) {
    let admin = sqlx::PgPool::connect(&pg.base_url)
        .await
        .expect("admin connect for drop schema");
    sqlx::query(&format!(r#"DROP SCHEMA IF EXISTS "{}" CASCADE"#, pg.schema))
        .execute(&admin)
        .await
        .expect("drop schema");
}

#[tokio::test]
async fn postgres_persists_instances_and_outbox_across_reconnect() {
    let retention = EventRetention {
        max_age: Duration::from_secs(3600),
        max_count: 1000,
    };
    let Ok(pg) = open_isolated_postgres(retention.clone()).await else {
        return;
    };
    let store = pg.store.clone();

    let instance_id = InstanceId::new_random();
    let instance = InstanceRecord::new(InstanceResponse {
        id: instance_id.clone(),
        tenant: "tenant-a".into(),
        node_id: Some("origin-1".into()),
        status: InstanceStatus::Ready,
        live: false,
        endpoints: vec![],
        health: None,
        labels: Default::default(),
        provider_job_id: Some("fc-1".into()),
    });
    store
        .insert_instance(instance)
        .await
        .expect("insert instance");

    let artifact_id = ArtifactId::new_random();
    store
        .insert_artifact(ArtifactRecord(ArtifactResponse {
            id: artifact_id.clone(),
            kind: ArtifactKind::RootfsSnapshot,
            digest: "sha256:0000000000000000000000000000000000000000000000000000000000000000"
                .into(),
            replication_status: "pending".into(),
            source: serde_json::json!({ "file": "/tmp/rootfs" }),
        }))
        .await
        .expect("insert artifact");

    store
        .upsert_node(NodeRecord {
            host_id: "origin-1".into(),
            kvm: true,
            vcpu_free: 8,
            mem_mb_free: 16_384,
            vcpu_reserved: 0,
            mem_mb_reserved: 0,
            instances_running: 1,
            schedulable: true,
            last_seen: Utc::now(),
            token_hash: Some("hash".into()),
        })
        .await
        .expect("upsert node");

    let stored = store
        .append_event(CartonEvent::InstanceReady {
            instance_id: instance_id.clone(),
            endpoints: vec![],
            labels: Default::default(),
            at: Utc::now(),
        })
        .await
        .expect("append event");
    let event_id = stored.id;

    drop(store);

    let store2 = open_postgres(&pg.url, retention)
        .await
        .expect("reopen postgres");

    let got = store2
        .get_instance(&instance_id)
        .await
        .expect("get instance after reopen");
    assert_eq!(got.tenant, "tenant-a");
    assert_eq!(got.status, InstanceStatus::Ready);

    let events = store2
        .list_events_after(None, 10)
        .await
        .expect("list events");
    assert!(events.iter().any(|e| e.id == event_id));

    drop_isolated_postgres(&pg).await;
}

#[tokio::test]
async fn postgres_list_events_respects_page_cap_not_negative_limit() {
    let Ok(pg) = open_isolated_postgres(EventRetention {
        max_age: Duration::from_secs(3600),
        max_count: 10_000,
    })
    .await
    else {
        return;
    };
    let store = pg.store.clone();

    for _ in 0..3 {
        store
            .append_event(CartonEvent::InstanceLive {
                instance_id: InstanceId::new_random(),
                at: Utc::now(),
            })
            .await
            .expect("append");
    }

    let all = store
        .list_events_after(None, usize::MAX)
        .await
        .expect("usize::MAX must not produce SQL LIMIT -1");
    assert_eq!(all.len(), 3);

    let page = store
        .list_events_after(None, EVENT_LIST_PAGE_SIZE + 100)
        .await
        .expect("capped page");
    assert_eq!(page.len(), 3);

    drop_isolated_postgres(&pg).await;
}

#[tokio::test]
async fn postgres_delete_wins_over_stale_live_patch() {
    let Ok(pg) = open_isolated_postgres(EventRetention {
        max_age: Duration::from_secs(3600),
        max_count: 1000,
    })
    .await
    else {
        return;
    };
    let store = pg.store.clone();

    let id = InstanceId::new_random();
    store
        .insert_instance(InstanceRecord::new(InstanceResponse {
            id: id.clone(),
            tenant: "t".into(),
            node_id: None,
            status: InstanceStatus::Ready,
            live: false,
            endpoints: vec![],
            health: None,
            labels: Default::default(),
            provider_job_id: None,
        }))
        .await
        .expect("insert");

    store.stop_instance_row(&id, None).await.expect("stop");

    let err = store
        .patch_instance_live(
            InstanceLivePatch {
                instance_id: id.clone(),
                live: true,
            },
            None,
        )
        .await
        .expect_err("live patch after stop must fail");
    assert!(matches!(err, carton_store::StoreError::Conflict(_)));

    let rec = store.get_instance(&id).await.expect("get");
    assert_eq!(rec.status, InstanceStatus::Stopped);
    assert!(!rec.live);

    drop_isolated_postgres(&pg).await;
}

#[tokio::test]
async fn postgres_stop_then_delete_emits_instance_deleted() {
    let Ok(pg) = open_isolated_postgres(EventRetention {
        max_age: Duration::from_secs(3600),
        max_count: 1000,
    })
    .await
    else {
        return;
    };
    let store = pg.store.clone();

    let id = InstanceId::new_random();
    store
        .insert_instance(InstanceRecord::new(InstanceResponse {
            id: id.clone(),
            tenant: "t".into(),
            node_id: None,
            status: InstanceStatus::Ready,
            live: false,
            endpoints: vec![],
            health: None,
            labels: [("synvoid.site_id".into(), "site-1".into())]
                .into_iter()
                .collect(),
            provider_job_id: None,
        }))
        .await
        .expect("insert");

    store.stop_instance_row(&id, None).await.expect("stop");

    store
        .delete_instance_row(
            &id,
            CartonEvent::InstanceDeleted {
                instance_id: id.clone(),
                labels: Default::default(),
                at: Utc::now(),
            },
        )
        .await
        .expect("delete after stop must still emit");

    let events = store.list_events_after(None, 10).await.expect("events");
    assert!(
        events
            .iter()
            .any(|e| matches!(e.payload, CartonEvent::InstanceDeleted { .. })),
        "expected InstanceDeleted in outbox"
    );

    store
        .delete_instance_row(
            &id,
            CartonEvent::InstanceDeleted {
                instance_id: id.clone(),
                labels: Default::default(),
                at: Utc::now(),
            },
        )
        .await
        .expect("idempotent delete");

    assert_eq!(
        events.len(),
        store
            .list_events_after(None, 10)
            .await
            .expect("events")
            .len(),
        "second delete must not duplicate outbox row"
    );

    drop_isolated_postgres(&pg).await;
}

#[tokio::test]
async fn postgres_insert_instance_with_event_is_atomic() {
    let Ok(pg) = open_isolated_postgres(EventRetention {
        max_age: Duration::from_secs(3600),
        max_count: 1000,
    })
    .await
    else {
        return;
    };
    let store = pg.store.clone();

    let id = InstanceId::new_random();
    let stored = store
        .insert_instance_with_event(
            InstanceRecord::new(InstanceResponse {
                id: id.clone(),
                tenant: "t".into(),
                node_id: None,
                status: InstanceStatus::Ready,
                live: false,
                endpoints: vec![],
                health: None,
                labels: Default::default(),
                provider_job_id: None,
            }),
            Some(CartonEvent::InstanceReady {
                instance_id: id.clone(),
                endpoints: vec![],
                labels: Default::default(),
                at: Utc::now(),
            }),
        )
        .await
        .expect("atomic write");
    assert!(stored.is_some());

    let events = store.list_events_after(None, 10).await.expect("events");
    assert_eq!(events.len(), 1);
    assert!(store.get_instance(&id).await.is_ok());

    drop_isolated_postgres(&pg).await;
}

#[tokio::test]
async fn postgres_placement_releases_capacity_after_ready_delete() {
    let Ok(pg) = open_isolated_postgres(EventRetention {
        max_age: Duration::from_secs(3600),
        max_count: 1000,
    })
    .await
    else {
        return;
    };
    let store = pg.store.clone();

    store
        .upsert_node(NodeRecord {
            host_id: "pg-worker".into(),
            kvm: true,
            vcpu_free: 8,
            mem_mb_free: 8192,
            vcpu_reserved: 0,
            mem_mb_reserved: 0,
            instances_running: 0,
            schedulable: true,
            last_seen: Utc::now(),
            token_hash: None,
        })
        .await
        .expect("upsert node");

    let id = InstanceId::new_random();
    let body = CreateInstanceRequest {
        name: "pg".into(),
        tenant: "t".into(),
        artifact_id: "art".into(),
        provider: ProviderRef {
            provider_type: "process-local".into(),
            preferences: serde_json::Value::Null,
        },
        kernel_artifact_id: String::new(),
        resources: InstanceResources {
            vcpu: 3,
            memory_mb: 1536,
        },
        network: InstanceNetwork::default(),
        env: BTreeMap::new(),
        labels: BTreeMap::new(),
    };
    let pending = InstanceRecord::new(InstanceResponse {
        id: id.clone(),
        tenant: "t".into(),
        node_id: None,
        status: InstanceStatus::Pending,
        live: false,
        endpoints: vec![],
        health: None,
        labels: BTreeMap::new(),
        provider_job_id: None,
    });

    store
        .place_and_insert_instance(0, &["pg-worker".into()], false, &body, pending)
        .await
        .expect("place");

    let mut ready = store.get_instance(&id).await.unwrap().response;
    ready.status = InstanceStatus::Ready;
    ready.node_id = Some("pg-worker".into());
    store
        .replace_instance_guarded(
            InstanceWriteGuard::NotStopped,
            InstanceRecord::new(ready),
            None,
        )
        .await
        .expect("ready");

    let rec = store.get_instance(&id).await.unwrap();
    assert_eq!(rec.reserved_vcpu, 3);
    let node = store.get_node("pg-worker").await.unwrap();
    assert_eq!(node.vcpu_reserved, 3);
    assert_eq!(node.mem_mb_reserved, 1536);

    store
        .delete_instance_row(
            &id,
            CartonEvent::InstanceDeleted {
                instance_id: id.clone(),
                labels: Default::default(),
                at: Utc::now(),
            },
        )
        .await
        .expect("delete");

    let node = store.get_node("pg-worker").await.unwrap();
    assert_eq!(node.vcpu_reserved, 0);
    assert_eq!(node.mem_mb_reserved, 0);

    drop_isolated_postgres(&pg).await;
}

async fn seed_pg_worker(store: &carton_store::SharedStore) {
    store
        .upsert_node(NodeRecord {
            host_id: "pg-worker".into(),
            kvm: true,
            vcpu_free: 8,
            mem_mb_free: 8192,
            vcpu_reserved: 0,
            mem_mb_reserved: 0,
            instances_running: 0,
            schedulable: true,
            last_seen: Utc::now(),
            token_hash: None,
        })
        .await
        .expect("upsert node");
}

fn pg_create_body(vcpu: u32, mem: u32) -> CreateInstanceRequest {
    CreateInstanceRequest {
        name: "pg".into(),
        tenant: "t".into(),
        artifact_id: "art".into(),
        provider: ProviderRef {
            provider_type: "process-local".into(),
            preferences: serde_json::Value::Null,
        },
        kernel_artifact_id: String::new(),
        resources: InstanceResources {
            vcpu,
            memory_mb: mem,
        },
        network: InstanceNetwork::default(),
        env: BTreeMap::new(),
        labels: BTreeMap::new(),
    }
}

async fn pg_place_ready(store: &carton_store::SharedStore, vcpu: u32, mem: u32) -> InstanceId {
    let id = InstanceId::new_random();
    let body = pg_create_body(vcpu, mem);
    let pending = InstanceRecord::new(InstanceResponse {
        id: id.clone(),
        tenant: "t".into(),
        node_id: None,
        status: InstanceStatus::Pending,
        live: false,
        endpoints: vec![],
        health: None,
        labels: BTreeMap::new(),
        provider_job_id: None,
    });
    store
        .place_and_insert_instance(0, &["pg-worker".into()], false, &body, pending)
        .await
        .expect("place");
    let mut ready = store.get_instance(&id).await.unwrap().response;
    ready.status = InstanceStatus::Ready;
    ready.node_id = Some("pg-worker".into());
    store
        .replace_instance_guarded(
            InstanceWriteGuard::NotStopped,
            InstanceRecord::new(ready),
            None,
        )
        .await
        .expect("ready");
    id
}

#[tokio::test]
async fn postgres_stop_releases_placement_capacity() {
    let Ok(pg) = open_isolated_postgres(EventRetention {
        max_age: Duration::from_secs(3600),
        max_count: 1000,
    })
    .await
    else {
        return;
    };
    let store = pg.store.clone();
    seed_pg_worker(&store).await;
    let id = pg_place_ready(&store, 2, 1024).await;

    store.stop_instance_row(&id, None).await.expect("stop");

    let node = store.get_node("pg-worker").await.unwrap();
    assert_eq!(node.vcpu_reserved, 0);
    assert_eq!(node.mem_mb_reserved, 0);

    drop_isolated_postgres(&pg).await;
}

#[tokio::test]
async fn postgres_failed_create_release_frees_capacity() {
    let Ok(pg) = open_isolated_postgres(EventRetention {
        max_age: Duration::from_secs(3600),
        max_count: 1000,
    })
    .await
    else {
        return;
    };
    let store = pg.store.clone();
    seed_pg_worker(&store).await;

    let id = InstanceId::new_random();
    let body = pg_create_body(4, 2048);
    let pending = InstanceRecord::new(InstanceResponse {
        id: id.clone(),
        tenant: "t".into(),
        node_id: None,
        status: InstanceStatus::Pending,
        live: false,
        endpoints: vec![],
        health: None,
        labels: BTreeMap::new(),
        provider_job_id: None,
    });
    store
        .place_and_insert_instance(0, &["pg-worker".into()], false, &body, pending)
        .await
        .expect("place");

    let mut failed = store.get_instance(&id).await.unwrap().response;
    failed.status = InstanceStatus::Failed;
    store
        .replace_instance_guarded(
            InstanceWriteGuard::NotStopped,
            InstanceRecord::new(failed),
            None,
        )
        .await
        .expect("failed");
    store
        .release_instance_placement(&id)
        .await
        .expect("release");

    let node = store.get_node("pg-worker").await.unwrap();
    assert_eq!(node.vcpu_reserved, 0);
    assert_eq!(node.mem_mb_reserved, 0);

    drop_isolated_postgres(&pg).await;
}

#[tokio::test]
async fn postgres_concurrent_stop_and_delete_release_capacity() {
    let Ok(pg) = open_isolated_postgres(EventRetention {
        max_age: Duration::from_secs(3600),
        max_count: 1000,
    })
    .await
    else {
        return;
    };
    let store = pg.store.clone();
    seed_pg_worker(&store).await;

    let id = pg_place_ready(&store, 2, 1024).await;
    let node = store.get_node("pg-worker").await.unwrap();
    assert_eq!(node.vcpu_reserved, 2);

    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let store_stop = store.clone();
    let store_del = store.clone();
    let id_stop = id.clone();
    let id_del = id.clone();
    let b_stop = barrier.clone();
    let b_del = barrier.clone();
    let (ra, rb) = tokio::join!(
        async move {
            b_stop.wait().await;
            store_stop.stop_instance_row(&id_stop, None).await
        },
        async move {
            b_del.wait().await;
            store_del
                .delete_instance_row(
                    &id_del,
                    CartonEvent::InstanceDeleted {
                        instance_id: id_del.clone(),
                        labels: Default::default(),
                        at: Utc::now(),
                    },
                )
                .await
        }
    );
    assert!(
        ra.is_ok() ^ rb.is_ok(),
        "exactly one of stop/delete should win"
    );

    let node = store.get_node("pg-worker").await.unwrap();
    assert_eq!(node.vcpu_reserved, 0);
    assert_eq!(node.mem_mb_reserved, 0);

    drop_isolated_postgres(&pg).await;
}

#[tokio::test]
async fn unowned_run_and_session_requests_do_not_create_durable_work() {
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use carton_config::{NodeWsSection, RuntimeSection};
    use carton_controller_api::{build_router, ControllerState};
    use carton_object_store::FileObjectStorage;
    use carton_provider::ProviderRegistry;
    use std::sync::Arc;
    use tower::ServiceExt;

    let Ok(pg) = open_isolated_postgres(EventRetention {
        max_age: Duration::from_secs(3600),
        max_count: 1000,
    })
    .await
    else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let app = build_router(ControllerState::new(
        pg.store.clone(),
        Arc::new(FileObjectStorage::open(dir.path()).unwrap()),
        Arc::new(ProviderRegistry::new()),
        "test-key".into(),
        "binder-key".into(),
        true,
        true,
        20,
        RuntimeSection::default(),
        NodeWsSection::default(),
    ));
    for (path, body) in [
        (
            "/v1/runs",
            serde_json::json!({"artifact_id":"art_fixture", "provider":{"type":"local-firecracker"}}),
        ),
        (
            "/v1/sessions",
            serde_json::json!({"tenant":"fixture", "repo_url":"https://example.invalid/unused", "provider":{"type":"process-local"}}),
        ),
    ] {
        for _ in 0..3 {
            let req = Request::builder()
                .method("POST")
                .uri(path)
                .header("authorization", "Bearer test-key")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap();
            assert_eq!(
                app.clone().oneshot(req).await.unwrap().status(),
                StatusCode::NOT_IMPLEMENTED
            );
        }
    }
    let pool = sqlx::PgPool::connect(&pg.url).await.unwrap();
    for table in ["runs", "sessions", "instances", "events_outbox"] {
        let count: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {table}"))
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 0, "unexpected durable records in {table}");
    }
    pool.close().await;
    drop(app);
    drop_isolated_postgres(&pg).await;
}
