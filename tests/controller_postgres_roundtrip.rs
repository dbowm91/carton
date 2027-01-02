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
async fn node_start_failure_has_one_sanitized_durable_operator_event() {
    use carton_config::{NodeConfig, NodeWsSection, RuntimeSection};
    use carton_controller_api::node::lifecycle::apply_instance_status_report;
    use carton_controller_api::{build_router, ControllerState, SharedObjectStorage};
    use carton_node_agent::{NodeAgent, NodeCommandHandler};
    use carton_node_protocol::{
        encode_message, parse_message, NodeMessage, RegisterNode, StartInstanceCommand,
    };
    use carton_object_store::FileObjectStorage;
    use carton_provider::ProviderRegistry;
    use carton_wire::{InstanceFailure, InstanceFailureReason, InstanceFailureStage};
    use futures_util::{SinkExt, StreamExt};
    use std::sync::Arc;
    use tempfile::TempDir;
    use tokio::net::TcpListener;
    use tokio_tungstenite::{connect_async, tungstenite::Message};

    let retention = EventRetention {
        max_age: Duration::from_secs(3600),
        max_count: 1000,
    };
    let Ok(pg) = open_isolated_postgres(retention.clone()).await else {
        return;
    };
    let store = pg.store.clone();
    let dir = TempDir::new().unwrap();
    let state = ControllerState::new(
        store.clone(),
        Arc::new(FileObjectStorage::open(dir.path()).unwrap()) as SharedObjectStorage,
        Arc::new(ProviderRegistry::new()),
        "operator-key".into(),
        "binder-key".into(),
        false,
        false,
        20,
        RuntimeSection::default(),
        NodeWsSection::default(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = build_router(state.clone());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let base = format!("http://{addr}");
    let client = reqwest::Client::new();
    let enrolled: carton_wire::EnrollNodeResponse = client
        .post(format!("{base}/v1/nodes"))
        .bearer_auth("operator-key")
        .json(&serde_json::json!({ "host_id": "failure-node" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let instance_id = InstanceId::new_random();
    store
        .insert_instance(InstanceRecord::new(InstanceResponse {
            id: instance_id.clone(),
            tenant: "test-tenant".into(),
            node_id: Some("failure-node".into()),
            status: InstanceStatus::Starting,
            live: false,
            endpoints: vec![],
            health: None,
            labels: Default::default(),
            provider_job_id: None,
        }))
        .await
        .unwrap();
    let (mut ws, _) = connect_async(format!("ws://{addr}/v1/node/connect"))
        .await
        .unwrap();
    ws.send(Message::Text(
        encode_message(&NodeMessage::Register(RegisterNode {
            host_id: "failure-node".into(),
            token: enrolled.token.clone(),
            kvm: false,
            vcpu_free: 1,
            mem_mb_free: 512,
            instances_running: 0,
        }))
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    let registration = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        parse_message(registration.to_text().unwrap()).unwrap(),
        NodeMessage::RegisterAck { ok: true, .. }
    ));

    let mut cfg = NodeConfig::default();
    cfg.controller.url = base.clone();
    cfg.controller.node_token_env = format!(
        "CARTON_TEST_FAILURE_TOKEN_{}",
        uuid::Uuid::new_v4().simple()
    );
    std::env::set_var(&cfg.controller.node_token_env, &enrolled.token);
    let env_key = cfg.controller.node_token_env.clone();
    cfg.network.artifact_cache_dir = dir.path().join("cache").display().to_string();
    let agent = NodeAgent::new(cfg, Arc::new(ProviderRegistry::new()));
    let marker = "SYNTHETIC_SECRET_PATH_DO_NOT_RETAIN";
    // Malformed artifact fails in the actual agent before provider or network I/O.
    let reports = agent
        .handle_controller_message(NodeMessage::StartInstance(StartInstanceCommand {
            command_id: "failure-command".into(),
            instance_id: instance_id.as_str().into(),
            provider_type: "local-firecracker".into(),
            expose_port: 8080,
            artifact_id: marker.into(),
            kernel_artifact_id: marker.into(),
            resources: InstanceResources::default(),
        }))
        .await;
    std::env::remove_var(env_key);
    let expected = InstanceFailure::new(
        InstanceFailureStage::ArtifactResolution,
        InstanceFailureReason::OperationFailed,
    );
    let NodeMessage::InstanceStatusReport(mut report) = reports[0].clone() else {
        panic!("missing failed report")
    };
    assert_eq!(report.status, "failed");
    assert_eq!(report.failure, Some(expected));
    assert!(report.message.is_none());
    assert!(!encode_message(&reports[1]).unwrap().contains(marker));
    assert_eq!(agent.pending_outbound_reports().await.len(), 1);

    // A foreign node cannot create the failure event, even for a valid instance id.
    assert!(
        apply_instance_status_report(&state, "different-node", &report)
            .await
            .is_err()
    );
    assert_eq!(
        store.get_instance(&instance_id).await.unwrap().status,
        InstanceStatus::Starting
    );
    assert!(store.list_events_after(None, 10).await.unwrap().is_empty());
    // Old nodes can send arbitrary text in message. Explicitly ignore it even on a typed report.
    report.message = Some(marker.into());
    // Unrelated or contradictory process details cannot become operator receipts.
    let mut contradictory = expected;
    contradictory.exit_code = Some(255);
    contradictory.signal = Some(64);
    report.failure = Some(contradictory);
    for _ in 0..2 {
        ws.send(Message::Text(
            encode_message(&NodeMessage::InstanceStatusReport(report.clone()))
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
        let ack = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            matches!(parse_message(ack.to_text().unwrap()).unwrap(), NodeMessage::InstanceStatusReportAck { report_id } if report_id == report.report_id)
        );
    }
    agent.on_status_report_acked(&report.report_id).await;
    assert!(agent.pending_outbound_reports().await.is_empty());
    assert_eq!(
        store.get_instance(&instance_id).await.unwrap().status,
        InstanceStatus::Failed
    );
    let reopened = open_postgres(&pg.url, retention).await.unwrap();
    let events = reopened.list_events_after(None, 10).await.unwrap();
    assert_eq!(events.len(), 1);
    assert!(
        matches!(&events[0].payload, CartonEvent::InstanceFailed { instance_id: id, failure, .. } if *id == instance_id && *failure == expected)
    );
    assert!(!serde_json::to_string(&events[0]).unwrap().contains(marker));
    assert_eq!(
        client
            .get(format!("{base}/v1/events"))
            .bearer_auth(&enrolled.token)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let mut stream = client
        .get(format!("{base}/v1/events"))
        .bearer_auth("operator-key")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .bytes_stream();
    let event = tokio::time::timeout(Duration::from_secs(5), async {
        let mut received = String::new();
        while let Some(chunk) = stream.next().await {
            received.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
            if received.contains("event: instance.failed")
                && received.contains("artifact_resolution")
                && received.ends_with("\n\n")
            {
                return received;
            }
        }
        panic!("missing persisted operator failure event")
    })
    .await
    .unwrap();
    assert!(!event.contains(marker));
    assert!(!event.contains(&enrolled.token));
    assert!(event.contains("operation_failed"));
    drop(stream);
    // An older node's message-only report is accepted as an unknown diagnostic,
    // never as an arbitrary text receipt. Replay after the typed event cursor.
    let legacy_id = InstanceId::new_random();
    let mut legacy = store.get_instance(&instance_id).await.unwrap().response;
    legacy.id = legacy_id.clone();
    legacy.status = InstanceStatus::Starting;
    store
        .insert_instance(InstanceRecord::new(legacy))
        .await
        .unwrap();
    let legacy_report = serde_json::json!({
        "type": "instance_status_report", "report_id": "legacy-report",
        "instance_id": legacy_id.as_str(), "status": "failed", "endpoints": [],
        "provider_job_id": null, "message": marker,
    });
    ws.send(Message::Text(legacy_report.to_string().into()))
        .await
        .unwrap();
    let ack = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        matches!(parse_message(ack.to_text().unwrap()).unwrap(), NodeMessage::InstanceStatusReportAck { report_id } if report_id == "legacy-report")
    );
    let legacy_events = reopened
        .list_events_after(Some(events[0].id), 10)
        .await
        .unwrap();
    assert_eq!(legacy_events.len(), 1);
    assert!(
        matches!(&legacy_events[0].payload, CartonEvent::InstanceFailed { instance_id: id, failure, .. } if *id == legacy_id && *failure == InstanceFailure::new(InstanceFailureStage::Unknown, InstanceFailureReason::Unknown))
    );
    let mut replay = client
        .get(format!("{base}/v1/events"))
        .bearer_auth("operator-key")
        .header("Last-Event-ID", events[0].id)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .bytes_stream();
    let receipt = tokio::time::timeout(Duration::from_secs(5), async {
        let mut text = String::new();
        while let Some(chunk) = replay.next().await {
            text.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
            if text.ends_with("\n\n") {
                return text;
            }
        }
        panic!("missing replayed legacy failure event")
    })
    .await
    .unwrap();
    assert!(receipt.contains("instance.failed") && receipt.contains("unknown"));
    assert!(!receipt.contains(marker) && !receipt.contains("artifact_resolution"));
    drop(replay);
    ws.close(None).await.unwrap();
    server.abort();
    let _ = server.await;
    drop(state);
    drop(reopened);
    drop_isolated_postgres(&pg).await;
}
