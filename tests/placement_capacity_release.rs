//! Regression: instance placement reservations survive status updates and release on delete/stop/fail.

use std::collections::BTreeMap;
use std::sync::Arc;

use carton_core::InstanceId;
use carton_events::CartonEvent;
use carton_store::{
    EventRetention, InMemoryStore, InstanceRecord, InstanceWriteGuard, NodeRecord, SharedStore,
};
use carton_wire::{
    CreateInstanceRequest, InstanceNetwork, InstanceResources, InstanceResponse, InstanceStatus,
    ProviderRef,
};
use chrono::Utc;

fn create_body(tenant: &str, vcpu: u32, mem: u32) -> CreateInstanceRequest {
    CreateInstanceRequest {
        name: "workload".into(),
        tenant: tenant.into(),
        artifact_id: "art_demo".into(),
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

async fn seed_node(store: &SharedStore) {
    store
        .upsert_node(NodeRecord {
            host_id: "worker-a".into(),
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

fn pending_instance(id: InstanceId, tenant: &str) -> InstanceRecord {
    InstanceRecord::new(InstanceResponse {
        id,
        tenant: tenant.into(),
        node_id: None,
        status: InstanceStatus::Pending,
        live: false,
        endpoints: vec![],
        health: None,
        labels: BTreeMap::new(),
        provider_job_id: None,
    })
}

#[tokio::test]
async fn memory_reserved_survives_ready_update_and_releases_on_delete() {
    let store: SharedStore = Arc::new(InMemoryStore::new(EventRetention::default()));
    seed_node(&store).await;
    let id = InstanceId::new_random();
    let body = create_body("tenant-a", 2, 1024);
    let connected = vec!["worker-a".into()];

    store
        .place_and_insert_instance(
            0,
            &connected,
            false,
            &body,
            pending_instance(id.clone(), "tenant-a"),
        )
        .await
        .expect("place");

    let mut ready = store.get_instance(&id).await.unwrap().response;
    ready.status = InstanceStatus::Ready;
    ready.node_id = Some("worker-a".into());
    store
        .replace_instance_guarded(
            InstanceWriteGuard::NotStopped,
            InstanceRecord::new(ready),
            None,
        )
        .await
        .expect("ready");

    let rec = store.get_instance(&id).await.unwrap();
    assert_eq!(rec.reserved_vcpu, 2);
    assert_eq!(rec.reserved_mem_mb, 1024);
    let node = store.get_node("worker-a").await.unwrap();
    assert_eq!(node.vcpu_reserved, 2);
    assert_eq!(node.mem_mb_reserved, 1024);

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

    let node = store.get_node("worker-a").await.unwrap();
    assert_eq!(node.vcpu_reserved, 0);
    assert_eq!(node.mem_mb_reserved, 0);
    assert_eq!(node.instances_running, 0);
}

#[tokio::test]
async fn memory_failed_create_releases_capacity() {
    let store: SharedStore = Arc::new(InMemoryStore::new(EventRetention::default()));
    seed_node(&store).await;
    let id = InstanceId::new_random();
    let body = create_body("tenant-b", 4, 2048);
    let connected = vec!["worker-a".into()];

    store
        .place_and_insert_instance(
            0,
            &connected,
            false,
            &body,
            pending_instance(id.clone(), "tenant-b"),
        )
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
        .expect("failed status");
    store
        .release_instance_placement(&id)
        .await
        .expect("release");

    let node = store.get_node("worker-a").await.unwrap();
    assert_eq!(node.vcpu_reserved, 0);
    assert_eq!(node.mem_mb_reserved, 0);
}

#[tokio::test]
async fn memory_stop_releases_capacity() {
    let store: SharedStore = Arc::new(InMemoryStore::new(EventRetention::default()));
    seed_node(&store).await;
    let id = InstanceId::new_random();
    let body = create_body("tenant-c", 1, 512);
    let connected = vec!["worker-a".into()];

    store
        .place_and_insert_instance(
            0,
            &connected,
            false,
            &body,
            pending_instance(id.clone(), "tenant-c"),
        )
        .await
        .expect("place");

    let mut ready = store.get_instance(&id).await.unwrap().response;
    ready.status = InstanceStatus::Ready;
    ready.node_id = Some("worker-a".into());
    store
        .replace_instance_guarded(
            InstanceWriteGuard::NotStopped,
            InstanceRecord::new(ready),
            None,
        )
        .await
        .expect("ready");

    store.stop_instance_row(&id, None).await.expect("stop");

    let node = store.get_node("worker-a").await.unwrap();
    assert_eq!(node.vcpu_reserved, 0);
    assert_eq!(node.mem_mb_reserved, 0);
    let rec = store.get_instance(&id).await.unwrap();
    assert_eq!(rec.reserved_vcpu, 0);
    assert_eq!(rec.reserved_mem_mb, 0);
}
