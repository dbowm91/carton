//! Durable store roundtrip against Postgres; run with a disposable database:
//!
//! ```bash
//! export DATABASE_URL=postgres://user:pass@localhost:5432/carton_test
//! cargo test -p carton --test controller_postgres_roundtrip -- --ignored
//! ```

use std::time::Duration;

use carton_core::{ArtifactId, InstanceId};
use carton_events::CartonEvent;
use carton_store::{open_postgres, ArtifactRecord, EventRetention, InstanceRecord, NodeRecord};
use carton_wire::{ArtifactKind, ArtifactResponse, InstanceResponse, InstanceStatus};
use chrono::Utc;

async fn fresh_database_url() -> String {
    std::env::var("DATABASE_URL").expect("DATABASE_URL must be set for postgres roundtrip tests")
}

#[tokio::test]
#[ignore = "requires DATABASE_URL and disposable Postgres"]
async fn postgres_persists_instances_and_outbox_across_reconnect() {
    let url = fresh_database_url().await;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let url = format!("{url}?application_name=carton_test_{suffix}");

    let retention = EventRetention {
        max_age: Duration::from_secs(3600),
        max_count: 1000,
    };

    let store = open_postgres(&url, retention.clone())
        .await
        .expect("open postgres");

    let instance_id = InstanceId::new_random();
    let instance = InstanceRecord(InstanceResponse {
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

    let store2 = open_postgres(&url, retention)
        .await
        .expect("reopen postgres");

    let got = store2
        .get_instance(&instance_id)
        .await
        .expect("get instance after reopen");
    assert_eq!(got.0.tenant, "tenant-a");
    assert_eq!(got.0.node_id.as_deref(), Some("origin-1"));
    assert_eq!(got.0.status, InstanceStatus::Ready);

    assert_eq!(
        store2
            .count_instances_for_tenant("tenant-a")
            .await
            .expect("count"),
        1
    );

    let nodes = store2.list_nodes().await.expect("list nodes");
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].host_id, "origin-1");

    let events = store2
        .list_events_after(None, 10)
        .await
        .expect("list events");
    assert!(events.iter().any(|e| e.id == event_id));
}
