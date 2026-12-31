use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

use carton_config::RuntimeSection;
use carton_wire::{Endpoint, EndpointScope};

use crate::fc_api::FirecrackerClient;
use crate::ipam::{gateway_addr, IpPool};
use crate::net::{self, ensure_nat_egress, static_ip_boot_arg};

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
    pub child: Child,
    pub api_socket: PathBuf,
    pub guest_ip: Ipv4Addr,
    pub tap: String,
    pub endpoints: Vec<Endpoint>,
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
    let _ = ensure_nat_egress(&runtime.overlay_cidr);
    let guest_ip = ip_pool.allocate()?;
    let gateway = gateway_addr(&runtime.overlay_cidr)?;
    let short = vm_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect::<String>();
    // IFNAMSIZ is 16 bytes including NUL; keep tap names ≤ 15 characters.
    let tap = format!("tap-{}", &short[short.len().saturating_sub(11)..]);
    net::ensure_tap(&runtime.bridge_name, &tap)?;

    let vm_dir = runtime.state_dir.join("vms").join(&short);
    std::fs::create_dir_all(&vm_dir).map_err(|e| VmError::Spawn(e.to_string()))?;

    let (child, api_socket) = if runtime.use_jailer {
        spawn_jailer(runtime, &short)?
    } else {
        let api_socket = vm_dir.join("firecracker.sock");
        let child = spawn_plain_firecracker(runtime, &api_socket)?;
        (child, api_socket)
    };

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
    let boot_args = static_ip_boot_arg(guest_ip, gateway);
    client.set_boot_source(kernel, &boot_args)?;
    client.attach_rootfs(rootfs)?;
    let mac = net::guest_mac(vm_id);
    client.attach_tap(&tap, &mac)?;
    client.start()?;

    let url = format!("http://{guest_ip}:{expose_port}");
    let endpoints = vec![Endpoint {
        scheme: "http".into(),
        host: guest_ip.to_string(),
        port: expose_port,
        url,
        scope: EndpointScope::Internal,
    }];

    Ok(RunningVm {
        job_id: format!("fc-{short}"),
        child,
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
    child: &mut Child,
) {
    let _ = child.kill();
    let _ = child.wait();
    let _ = net::delete_tap(tap);
    let _ = ip_pool.release(guest_ip);
    if api_socket.exists() {
        let _ = std::fs::remove_file(api_socket);
    }
    if let Some(parent) = api_socket.parent() {
        let _ = std::fs::remove_dir_all(parent);
    }
    let _ = runtime;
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
    let host_sock = runtime
        .jailer_chroot_base
        .join("firecracker")
        .join(jail_id)
        .join("root")
        .join(rel_sock);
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
