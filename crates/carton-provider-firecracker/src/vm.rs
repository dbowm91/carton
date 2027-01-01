use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};

use carton_config::RuntimeSection;
use carton_wire::{Endpoint, EndpointScope};

use crate::fc_api::FirecrackerClient;
use crate::ipam::{gateway_addr, IpPool};
use crate::net::{self, ensure_nat_egress, static_ip_boot_arg};
use crate::ownership::{spawn_io, SpawnReservation};

#[derive(Debug, thiserror::Error)]
pub enum VmError {
    #[error("ipam: {0}")]
    Ipam(#[from] crate::ipam::IpamError),
    #[error("net: {0}")]
    Net(#[from] crate::net::NetError),
    #[error("firecracker api: {0}")]
    Api(#[from] crate::fc_api::FcApiError),
    #[error("{0}")]
    Spawn(String),
}

#[derive(Debug)]
pub struct RunningVm {
    pub job_id: String,
    pub jail_id: String,
    pub child: Child,
    pub api_socket: PathBuf,
    pub guest_ip: Ipv4Addr,
    pub tap: String,
    pub endpoints: Vec<Endpoint>,
}

pub fn jail_tree(runtime: &RuntimeSection, jail_id: &str) -> PathBuf {
    runtime.jailer_chroot_base.join("firecracker").join(jail_id)
}

/// Copy boot artifacts into the jailer chroot and return guest-visible paths.
pub(crate) fn copy_jail_boot_artifacts(
    runtime: &RuntimeSection,
    jail_id: &str,
    kernel: &Path,
    rootfs: &Path,
) -> Result<(PathBuf, PathBuf), VmError> {
    let jail_root = jail_tree(runtime, jail_id).join("root");
    std::fs::create_dir_all(&jail_root).map_err(|e| VmError::Spawn(e.to_string()))?;
    let k_dst = jail_root.join("vmlinux");
    let r_dst = jail_root.join("rootfs.ext4");
    std::fs::copy(kernel, &k_dst).map_err(|e| VmError::Spawn(format!("jail kernel copy: {e}")))?;
    std::fs::copy(rootfs, &r_dst).map_err(|e| VmError::Spawn(format!("jail rootfs copy: {e}")))?;
    Ok((PathBuf::from("/vmlinux"), PathBuf::from("/rootfs.ext4")))
}

fn stop_owned_child(child: &mut Child) -> Result<(), VmError> {
    match child
        .try_wait()
        .map_err(|e| spawn_io("poll owned child", e))?
    {
        Some(_) => Ok(()),
        None => {
            if let Err(error) = child.kill() {
                if child
                    .try_wait()
                    .map_err(|e| spawn_io("poll owned child", e))?
                    .is_none()
                {
                    return Err(spawn_io("stop owned child", error));
                }
            }
            child.wait().map_err(|e| spawn_io("reap owned child", e))?;
            Ok(())
        }
    }
}

/// Revert only acquisitions witnessed by this attempt; preserve remaining
/// reservation on failure instead of recycling resources of uncertain ownership.
fn rollback_spawn(
    reservation: &SpawnReservation,
    ip_pool: &IpPool,
    guest_ip: Option<Ipv4Addr>,
    tap: &str,
    tap_created: bool,
    child: Option<&mut Child>,
    delete_tap: impl FnOnce(&str) -> Result<(), net::NetError>,
) -> Result<(), VmError> {
    if let Some(child) = child {
        stop_owned_child(child)?;
    }
    if tap_created {
        delete_tap(tap)?;
    }
    if let Some(ip) = guest_ip {
        ip_pool.release(ip)?;
    }
    reservation.clean_dirs()
}

#[allow(clippy::too_many_arguments)]
pub fn spawn_vm(
    runtime: &RuntimeSection,
    ip_pool: &IpPool,
    vm_id: &str,
    kernel: &Path,
    rootfs: &Path,
    vcpu: u32,
    mem_mib: u32,
    expose_port: u16,
) -> Result<RunningVm, VmError> {
    let gateway = gateway_addr(&runtime.overlay_cidr)?;
    let prefix = ip_pool.prefix_bits();
    let (reservation, jail_id, tap) = SpawnReservation::acquire(runtime, vm_id)?;
    let vm_dir = &reservation.vm_dir;
    let mut guest_ip = None;
    let mut tap_created = false;
    let mut child: Option<Child> = None;
    let mut api_socket = PathBuf::new();

    let result: Result<(), VmError> = (|| {
        net::validate_new_tap(&runtime.bridge_name, &tap)?;
        ensure_nat_egress(&runtime.overlay_cidr)?;
        let ip = ip_pool.allocate()?;
        guest_ip = Some(ip);
        reservation.bind_lease(ip)?;
        net::create_tap(&runtime.bridge_name, &tap)?;
        tap_created = true;
        net::configure_tap(&runtime.bridge_name, &tap)?;

        if runtime.use_jailer {
            let (c, sock) = spawn_jailer(runtime, &jail_id)?;
            child = Some(c);
            api_socket = sock;
        } else {
            api_socket = vm_dir.join("firecracker.sock");
            child = Some(spawn_plain_firecracker(runtime, &api_socket)?);
        }

        for _ in 0..100 {
            if api_socket.exists() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        if !api_socket.exists() {
            return Err(VmError::Spawn(
                "firecracker api socket did not appear".into(),
            ));
        }

        let (kernel_arg, rootfs_arg) = if runtime.use_jailer {
            copy_jail_boot_artifacts(runtime, &jail_id, kernel, rootfs)?
        } else {
            (kernel.to_path_buf(), rootfs.to_path_buf())
        };

        let client = FirecrackerClient::new(&api_socket);
        client.configure_machine(vcpu, mem_mib)?;
        let boot_args = static_ip_boot_arg(ip, gateway, prefix);
        client.set_boot_source(&kernel_arg, &boot_args)?;
        client.attach_rootfs(&rootfs_arg)?;
        let mac = net::guest_mac(vm_id);
        client.attach_tap(&tap, &mac)?;
        client.start()?;
        Ok(())
    })();

    if let Err(err) = result {
        if let Err(cleanup) = rollback_spawn(
            &reservation,
            ip_pool,
            guest_ip,
            &tap,
            tap_created,
            child.as_mut(),
            net::delete_tap,
        ) {
            return Err(VmError::Spawn(format!(
                "{err}; rollback incomplete: {cleanup}"
            )));
        }
        return Err(err);
    }

    let guest_ip = guest_ip.expect("successful create allocated IP");
    let url = format!("http://{guest_ip}:{expose_port}");
    let endpoints = vec![Endpoint {
        scheme: "http".into(),
        host: guest_ip.to_string(),
        port: expose_port,
        url,
        scope: EndpointScope::Internal,
    }];

    Ok(RunningVm {
        job_id: format!("fc-{jail_id}"),
        jail_id,
        child: child.expect("child started"),
        api_socket,
        guest_ip,
        tap,
        endpoints,
    })
}

/// Non-blocking child poll. `Ok(None)` means still running; `Err` is not treated as running.
pub fn child_exit_status(child: &mut Child) -> std::io::Result<Option<ExitStatus>> {
    child.try_wait()
}

#[allow(clippy::too_many_arguments)]
pub fn teardown_vm_checked(
    runtime: &RuntimeSection,
    ip_pool: &IpPool,
    api_socket: &Path,
    tap: &str,
    guest_ip: Ipv4Addr,
    jail_id: &str,
    child: &mut Child,
) -> Result<(), VmError> {
    teardown_vm_with(
        runtime,
        ip_pool,
        api_socket,
        tap,
        guest_ip,
        jail_id,
        child,
        net::delete_tap,
    )
}

#[allow(clippy::too_many_arguments)]
fn teardown_vm_with(
    runtime: &RuntimeSection,
    ip_pool: &IpPool,
    api_socket: &Path,
    tap: &str,
    guest_ip: Ipv4Addr,
    jail_id: &str,
    child: &mut Child,
    delete_tap: impl FnOnce(&str) -> Result<(), net::NetError>,
) -> Result<(), VmError> {
    let reservation = SpawnReservation::verify_existing(runtime, tap, jail_id, guest_ip)?;
    let expected_socket = if let Some(jail) = &reservation.jail_dir {
        jail.join("root/run/firecracker.socket")
    } else {
        reservation.vm_dir.join("firecracker.sock")
    };
    if api_socket != expected_socket {
        return Err(VmError::Spawn("unowned API socket".into()));
    }
    rollback_spawn(
        &reservation,
        ip_pool,
        Some(guest_ip),
        tap,
        true,
        Some(child),
        delete_tap,
    )
}

/// Legacy direct harness adapter. Provider code uses the checked result.
pub fn teardown_vm(
    runtime: &RuntimeSection,
    ip_pool: &IpPool,
    api_socket: &Path,
    tap: &str,
    guest_ip: Ipv4Addr,
    jail_id: &str,
    child: &mut Child,
) {
    if let Err(error) =
        teardown_vm_checked(runtime, ip_pool, api_socket, tap, guest_ip, jail_id, child)
    {
        tracing::warn!(%error, "firecracker teardown refused or incomplete");
    }
}

fn spawn_plain_firecracker(runtime: &RuntimeSection, api_socket: &Path) -> Result<Child, VmError> {
    if let Some(parent) = api_socket.parent() {
        std::fs::create_dir_all(parent).map_err(|e| VmError::Spawn(e.to_string()))?;
    }
    Command::new(&runtime.firecracker_bin)
        .arg("--api-sock")
        .arg(api_socket)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| VmError::Spawn(e.to_string()))
}

fn spawn_jailer(runtime: &RuntimeSection, jail_id: &str) -> Result<(Child, PathBuf), VmError> {
    let rel_sock = "run/firecracker.socket";
    let host_sock = jail_tree(runtime, jail_id).join("root").join(rel_sock);
    let child = Command::new(&runtime.jailer_bin)
        .arg("--id")
        .arg(jail_id)
        .arg("--exec-file")
        .arg(&runtime.firecracker_bin)
        .arg("--uid")
        .arg(runtime.jailer_uid.to_string())
        .arg("--gid")
        .arg(runtime.jailer_gid.to_string())
        .arg("--chroot-base-dir")
        .arg(&runtime.jailer_chroot_base)
        .arg("--")
        .arg("--api-sock")
        .arg(rel_sock)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| VmError::Spawn(e.to_string()))?;
    Ok((child, host_sock))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ipam::IpPool;
    use tempfile::TempDir;

    #[test]
    fn copies_boot_artifacts_into_jailer_root() {
        let dir = TempDir::new().unwrap();
        let kernel = dir.path().join("vmlinux.host");
        let rootfs = dir.path().join("rootfs.host");
        std::fs::write(&kernel, b"kernel-bytes").unwrap();
        std::fs::write(&rootfs, b"rootfs-bytes").unwrap();
        let runtime = RuntimeSection {
            jailer_chroot_base: dir.path().join("chroot"),
            ..Default::default()
        };
        let (k_arg, r_arg) =
            copy_jail_boot_artifacts(&runtime, "vmid42", &kernel, &rootfs).unwrap();
        assert_eq!(k_arg, PathBuf::from("/vmlinux"));
        assert_eq!(r_arg, PathBuf::from("/rootfs.ext4"));
        let jail_root = jail_tree(&runtime, "vmid42").join("root");
        assert_eq!(
            std::fs::read(jail_root.join("vmlinux")).unwrap(),
            b"kernel-bytes"
        );
        assert_eq!(
            std::fs::read(jail_root.join("rootfs.ext4")).unwrap(),
            b"rootfs-bytes"
        );
    }

    fn fixture_runtime(dir: &TempDir, use_jailer: bool) -> RuntimeSection {
        let firecracker_bin = dir.path().join("firecracker");
        std::fs::write(&firecracker_bin, b"fixture-not-executable").unwrap();
        RuntimeSection {
            state_dir: dir.path().join("state"),
            jailer_chroot_base: dir.path().join("chroot"),
            firecracker_bin,
            use_jailer,
            ..Default::default()
        }
    }

    #[test]
    fn teardown_removes_owned_jail_claim_and_vm_dirs() {
        let dir = TempDir::new().unwrap();
        let leases = dir.path().join("leases.json");
        let pool = IpPool::open("10.42.0.0/24", &leases).unwrap();
        let ip = pool.allocate().unwrap();
        let runtime = fixture_runtime(&dir, true);
        let (reservation, jail_id, tap) =
            SpawnReservation::acquire(&runtime, "teardownvm").unwrap();
        reservation.bind_lease(ip).unwrap();
        let jail = reservation.jail_dir.as_ref().unwrap();
        let api_sock = jail.join("root/run/firecracker.socket");
        std::fs::create_dir_all(api_sock.parent().unwrap()).unwrap();
        std::fs::write(&api_sock, b"").unwrap();
        let mut child = Command::new("sleep").arg("30").spawn().expect("sleep");
        teardown_vm_with(
            &runtime,
            &pool,
            &api_sock,
            &tap,
            ip,
            &jail_id,
            &mut child,
            |actual| {
                assert_eq!(actual, tap);
                Ok(())
            },
        )
        .unwrap();
        assert!(child.try_wait().unwrap().is_some());
        assert!(!jail.exists());
        assert!(!reservation.vm_dir.exists());
        assert!(!reservation.tap_claim.exists());
        assert_eq!(pool.allocate().unwrap(), ip);
    }

    #[test]
    fn unverified_teardown_refuses_before_child_or_tap_cleanup() {
        let dir = TempDir::new().unwrap();
        let pool = IpPool::open("10.42.0.0/24", dir.path().join("leases.json")).unwrap();
        let ip = pool.allocate().unwrap();
        let runtime = fixture_runtime(&dir, false);
        let (reservation, jail_id, tap) =
            SpawnReservation::acquire(&runtime, "teardownvm").unwrap();
        reservation.bind_lease(ip).unwrap();
        let api_sock = reservation.vm_dir.join("firecracker.sock");
        std::fs::write(&api_sock, b"keep").unwrap();
        let mut child = Command::new("sleep").arg("30").spawn().unwrap();

        // Wrong lease, foreign socket, and missing marker must not kill or delete.
        let wrong_ip = Ipv4Addr::new(10, 42, 0, 200);
        assert!(teardown_vm_with(
            &runtime,
            &pool,
            &api_sock,
            &tap,
            wrong_ip,
            &jail_id,
            &mut child,
            |_| panic!("unowned TAP")
        )
        .is_err());
        assert!(teardown_vm_with(
            &runtime,
            &pool,
            &dir.path().join("foreign"),
            &tap,
            ip,
            &jail_id,
            &mut child,
            |_| panic!("unowned TAP")
        )
        .is_err());
        std::fs::remove_file(reservation.tap_claim.join("owner")).unwrap();
        assert!(teardown_vm_with(
            &runtime,
            &pool,
            &api_sock,
            &tap,
            ip,
            &jail_id,
            &mut child,
            |_| panic!("unowned TAP")
        )
        .is_err());
        assert!(child.try_wait().unwrap().is_none());
        assert_eq!(std::fs::read(&api_sock).unwrap(), b"keep");
        assert_ne!(pool.allocate().unwrap(), ip);
        child.kill().unwrap();
        child.wait().unwrap();
    }

    #[test]
    fn child_exit_status_detects_finished_process() {
        let mut child = Command::new("false").spawn().expect("false");
        assert_eq!(child_exit_status(&mut child).unwrap(), None);
        let _ = child.wait();
        assert!(child_exit_status(&mut child).unwrap().is_some());
    }

    #[test]
    fn rollback_releases_only_acquired_lease_and_never_deletes_unacquired_tap() {
        let dir = TempDir::new().unwrap();
        let pool = IpPool::open("10.42.0.0/24", dir.path().join("leases.json")).unwrap();
        let ip = pool.allocate().unwrap();
        let runtime = fixture_runtime(&dir, false);
        let (reservation, _, tap) = SpawnReservation::acquire(&runtime, "testvm").unwrap();
        reservation.bind_lease(ip).unwrap();
        rollback_spawn(&reservation, &pool, Some(ip), &tap, false, None, |_| {
            panic!("unacquired TAP")
        })
        .unwrap();
        assert!(!reservation.vm_dir.exists());
        assert!(!reservation.tap_claim.exists());
        assert_eq!(pool.allocate().unwrap(), ip);
    }

    #[test]
    fn failed_tap_cleanup_retains_reservation_and_lease() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("leases.json");
        let pool = IpPool::open("10.42.0.0/24", &path).unwrap();
        let ip = pool.allocate().unwrap();
        let runtime = fixture_runtime(&dir, false);
        let (reservation, _, tap) = SpawnReservation::acquire(&runtime, "testvm").unwrap();
        reservation.bind_lease(ip).unwrap();
        let err = rollback_spawn(&reservation, &pool, Some(ip), &tap, true, None, |_| {
            Err(net::NetError::Other("synthetic cleanup failure".into()))
        })
        .unwrap_err();
        assert!(err.to_string().contains("synthetic cleanup failure"));
        assert!(reservation.vm_dir.exists());
        assert!(reservation.tap_claim.exists());
        assert!(SpawnReservation::acquire(&runtime, "testvm").is_err());
        assert_ne!(pool.allocate().unwrap(), ip);
        drop(pool);
        assert_ne!(
            IpPool::open("10.42.0.0/24", path)
                .unwrap()
                .allocate()
                .unwrap(),
            ip
        );
    }
}
