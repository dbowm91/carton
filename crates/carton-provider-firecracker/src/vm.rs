use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

use carton_config::RuntimeSection;
use carton_wire::{Endpoint, EndpointScope};

use crate::fc_api::FirecrackerClient;
use crate::ipam::{gateway_addr, IpPool};
use crate::net::{self, ensure_nat_egress, static_ip_boot_arg, tap_name_for_vm};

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

fn sanitize_vm_id(vm_id: &str) -> String {
    vm_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect()
}

pub fn jail_tree(runtime: &RuntimeSection, jail_id: &str) -> PathBuf {
    runtime.jailer_chroot_base.join("firecracker").join(jail_id)
}

/// Revert partial host resources when `spawn_vm` fails after allocation.
pub(crate) fn rollback_spawn(
    runtime: &RuntimeSection,
    ip_pool: &IpPool,
    guest_ip: Ipv4Addr,
    tap: &str,
    mut child: Option<Child>,
    jail_id: &str,
    vm_dir: &Path,
) {
    if let Some(mut c) = child.take() {
        let _ = c.kill();
        let _ = c.wait();
    }
    let _ = net::delete_tap(tap);
    let _ = ip_pool.release(guest_ip);
    let _ = std::fs::remove_dir_all(vm_dir);
    let jail = jail_tree(runtime, jail_id);
    if jail.exists() {
        let _ = std::fs::remove_dir_all(jail);
    }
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
    ensure_nat_egress(&runtime.overlay_cidr)?;
    let guest_ip = ip_pool.allocate()?;
    let gateway = gateway_addr(&runtime.overlay_cidr)?;
    let prefix = ip_pool.prefix_bits();
    let jail_id = sanitize_vm_id(vm_id);
    let tap = tap_name_for_vm(vm_id);
    let vm_dir = runtime.state_dir.join("vms").join(&jail_id);
    let mut child: Option<Child> = None;
    let mut api_socket = PathBuf::new();

    let result: Result<(), VmError> = (|| {
        net::ensure_tap(&runtime.bridge_name, &tap)?;
        std::fs::create_dir_all(&vm_dir).map_err(|e| VmError::Spawn(e.to_string()))?;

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

        let client = FirecrackerClient::new(&api_socket);
        client.configure_machine(vcpu, mem_mib)?;
        let boot_args = static_ip_boot_arg(guest_ip, gateway, prefix);
        client.set_boot_source(kernel, &boot_args)?;
        client.attach_rootfs(rootfs)?;
        let mac = net::guest_mac(vm_id);
        client.attach_tap(&tap, &mac)?;
        client.start()?;
        Ok(())
    })();

    if let Err(err) = result {
        rollback_spawn(runtime, ip_pool, guest_ip, &tap, child, &jail_id, &vm_dir);
        return Err(err);
    }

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

pub fn teardown_vm(
    runtime: &RuntimeSection,
    ip_pool: &IpPool,
    api_socket: &Path,
    tap: &str,
    guest_ip: Ipv4Addr,
    jail_id: &str,
    child: &mut Child,
) {
    let _ = child.kill();
    let _ = child.wait();
    let _ = net::delete_tap(tap);
    let _ = ip_pool.release(guest_ip);
    if api_socket.exists() {
        let _ = std::fs::remove_file(api_socket);
    }
    let jail = jail_tree(runtime, jail_id);
    if jail.exists() {
        let _ = std::fs::remove_dir_all(jail);
    }
    let vm_dir = runtime.state_dir.join("vms").join(jail_id);
    let _ = std::fs::remove_dir_all(vm_dir);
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
    fn rollback_releases_ip_lease() {
        let dir = TempDir::new().unwrap();
        let leases = dir.path().join("leases.json");
        let pool = IpPool::open("10.42.0.0/24", &leases).unwrap();
        let ip = pool.allocate().unwrap();
        let runtime = RuntimeSection {
            state_dir: dir.path().join("state"),
            bridge_name: "carton0".into(),
            overlay_cidr: "10.42.0.0/24".into(),
            use_jailer: false,
            ..Default::default()
        };
        rollback_spawn(
            &runtime,
            &pool,
            ip,
            "tap-deadbeef",
            None,
            "testvm",
            &runtime.state_dir.join("vms/testvm"),
        );
        let again = pool.allocate().unwrap();
        assert_eq!(again, ip);
    }
}
