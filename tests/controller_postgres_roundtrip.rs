//! Postgres integration tests. CI sets `DATABASE_URL` to the workflow service.

use std::time::Duration;

use carton_core::{ArtifactId, InstanceId};
use carton_events::CartonEvent;
use carton_store::{
    open_postgres, ArtifactRecord, EventRetention, InstanceLivePatch, InstanceRecord, NodeRecord,
    EVENT_LIST_PAGE_SIZE,
};
use carton_wire::{ArtifactKind, ArtifactResponse, InstanceResponse, InstanceStatus};
use chrono::Utc;

async fn open_isolated_postgres(
    retention: EventRetention,
) -> Option<(carton_store::SharedStore, String)> {
    let base = std::env::var("DATABASE_URL").ok()?;
    let schema = format!("carton_t_{}", uuid::Uuid::new_v4().simple());
    let admin = sqlx::PgPool::connect(&base).await.ok()?;
    sqlx::query(&format!(r#"CREATE SCHEMA IF NOT EXISTS "{schema}""#))
        .execute(&admin)
        .await
        .ok()?;
    let mut url =
        url::Url::parse(&base).expect("DATABASE_URL must be a valid postgres connection URL");
    url.set_query(None);
    url.query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    let url = url.to_string();
    let store = open_postgres(&url, retention).await.ok()?;
    Some((store, url))
}

#[tokio::test]
async fn postgres_persists_instances_and_outbox_across_reconnect() {
    let retention = EventRetention {
        max_age: Duration::from_secs(3600),
        max_count: 1000,
    };
    let Some((store, url)) = open_isolated_postgres(retention.clone()).await else {
        return;
    };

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
    assert_eq!(got.0.status, InstanceStatus::Ready);

    let events = store2
        .list_events_after(None, 10)
        .await
        .expect("list events");
    assert!(events.iter().any(|e| e.id == event_id));
}

#[tokio::test]
async fn postgres_list_events_respects_page_cap_not_negative_limit() {
    let Some((store, _url)) = open_isolated_postgres(EventRetention {
        max_age: Duration::from_secs(3600),
        max_count: 10_000,
    })
    .await
    else {
        return;
    };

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
}

#[tokio::test]
async fn postgres_delete_wins_over_stale_live_patch() {
    let Some((store, _url)) = open_isolated_postgres(EventRetention {
        max_age: Duration::from_secs(3600),
        max_count: 1000,
    })
    .await
    else {
        return;
    };

    let id = InstanceId::new_random();
    store
        .insert_instance(InstanceRecord(InstanceResponse {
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
        .expect_err("live patch after delete must fail");
    assert!(matches!(err, carton_store::StoreError::Conflict(_)));

    let rec = store.get_instance(&id).await.expect("get");
    assert_eq!(rec.0.status, InstanceStatus::Stopped);
    assert!(!rec.0.live);
}

#[tokio::test]
async fn postgres_insert_instance_with_event_is_atomic() {
    let Some((store, _url)) = open_isolated_postgres(EventRetention {
        max_age: Duration::from_secs(3600),
        max_count: 1000,
    })
    .await
    else {
        return;
    };

    let id = InstanceId::new_random();
    let stored = store
        .insert_instance_with_event(
            InstanceRecord(InstanceResponse {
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
}
