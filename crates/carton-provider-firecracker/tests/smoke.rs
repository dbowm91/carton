//! Boots a real microVM when KVM and guest artifacts are present.
//! Run on deadpool: `cargo test -p carton-provider-firecracker --test smoke -- --ignored --nocapture`

#![cfg(target_os = "linux")]

use carton_provider_firecracker::{ipam::IpPool, vm};

#[test]
#[ignore = "requires /dev/kvm, root network, firecracker, and guest artifacts"]
fn firecracker_boot_smoke() {
    let kernel = std::env::var("CARTON_SMOKE_KERNEL").expect("kernel path");
    let rootfs = std::env::var("CARTON_SMOKE_ROOTFS").expect("rootfs path");
    if !std::path::Path::new("/dev/kvm").exists() {
        panic!("KVM required");
    }
    let mut runtime = carton_config::RuntimeSection::default();
    if std::env::var("CARTON_PLAIN_FIRECRACKER").is_ok() {
        runtime.use_jailer = false;
    }
    let leases = runtime.state_dir.join("ip-leases-smoke.json");
    let pool = IpPool::open(&runtime.overlay_cidr, leases).unwrap();
    let mut vm = vm::spawn_vm(
        &runtime,
        &pool,
        "smoke",
        kernel.as_ref(),
        rootfs.as_ref(),
        1,
        512,
        8080,
    )
    .expect("spawn");
    vm::teardown_vm(
        &runtime,
        &pool,
        &vm.api_socket,
        &vm.tap,
        vm.guest_ip,
        &vm.jail_id,
        &mut vm.child,
    );
}
