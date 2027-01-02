use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};

use carton_config::RuntimeSection;
use carton_wire::{
    Endpoint, EndpointScope, InstanceFailure, InstanceFailureReason as Reason,
    InstanceFailureStage as Stage,
};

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
    #[error("{source}")]
    Start {
        failure: InstanceFailure,
        #[source]
        source: Box<VmError>,
    },
}

impl VmError {
    fn at_stage(self, stage: Stage) -> Self {
        self.with_failure(InstanceFailure::new(stage, Reason::OperationFailed))
    }

    fn with_failure(self, failure: InstanceFailure) -> Self {
        Self::Start {
            failure,
            source: Box::new(self),
        }
    }

    pub(crate) fn failure(&self) -> InstanceFailure {
        match self {
            Self::Start { failure, .. } => *failure,
            _ => InstanceFailure::new(Stage::Unknown, Reason::OperationFailed),
        }
    }
}

fn stage<E: Into<VmError>>(stage: Stage) -> impl FnOnce(E) -> VmError {
    move |error| error.into().at_stage(stage)
}

/// Observe only the owned child status; never retain stderr or a command line.
fn wait_for_api_socket(child: &mut Child, socket: &Path) -> Result<(), VmError> {
    for _ in 0..100 {
        if let Some(status) = child
            .try_wait()
            .map_err(|e| spawn_io("poll launcher", e).at_stage(Stage::ApiSocketWait))?
        {
            let mut failure = InstanceFailure::new(Stage::ApiSocketWait, Reason::ProcessExited);
            failure.exit_code = status.code().and_then(|code| u8::try_from(code).ok());
            #[cfg(unix)]
            {
                use std::os::unix::process::ExitStatusExt;
                failure.signal = status.signal().and_then(|signal| u8::try_from(signal).ok());
            }
            return Err(VmError::Spawn(
                "firecracker launcher exited before API socket appeared".into(),
            )
            .with_failure(failure));
        }
        if socket.exists() {
            return Ok(());
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    Err(
        VmError::Spawn("firecracker api socket did not appear".into())
            .with_failure(InstanceFailure::new(Stage::ApiSocketWait, Reason::Timeout)),
    )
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

/// Prepare boot artifacts in the exclusively reserved jail before launching it.
#[cfg(target_os = "linux")]
fn copy_jail_boot_artifacts(
    runtime: &RuntimeSection,
    reservation: &SpawnReservation,
    kernel: &Path,
    rootfs: &Path,
) -> Result<(PathBuf, PathBuf), VmError> {
    use std::ffi::CStr;
    use std::fs::{File, OpenOptions, Permissions};
    use std::os::fd::{AsRawFd, FromRawFd};
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};

    fn open_child(
        parent: &File,
        name: &CStr,
        flags: libc::c_int,
        mode: libc::mode_t,
    ) -> std::io::Result<File> {
        // Only fixed leaf names are opened relative to a verified directory FD.
        let fd = unsafe { libc::openat(parent.as_raw_fd(), name.as_ptr(), flags, mode) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: openat returned a fresh descriptor owned by this caller.
        Ok(unsafe { File::from_raw_fd(fd) })
    }

    fn copy_owned(
        source: &Path,
        jail: &File,
        name: &CStr,
        uid: u32,
        gid: u32,
        mode: u32,
    ) -> Result<(), VmError> {
        let mut source = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(source)
            .map_err(|e| spawn_io("open boot artifact", e))?;
        if !source
            .metadata()
            .map_err(|e| spawn_io("inspect boot artifact", e))?
            .is_file()
        {
            return Err(VmError::Spawn("boot artifact is not a regular file".into()));
        }
        let mut target = open_child(
            jail,
            name,
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            0o600,
        )
        .map_err(|e| spawn_io("create exclusive jail boot copy", e))?;
        std::io::copy(&mut source, &mut target)
            .map_err(|e| spawn_io("copy jail boot artifact", e))?;
        // Change only the descriptor of the newly created copy, never a source
        // or caller-selected existing path.
        if unsafe { libc::fchown(target.as_raw_fd(), uid, gid) } != 0 {
            return Err(spawn_io(
                "set jail boot copy owner",
                std::io::Error::last_os_error(),
            ));
        }
        target
            .set_permissions(Permissions::from_mode(mode))
            .map_err(|e| spawn_io("set jail boot copy mode", e))?;
        let actual = target
            .metadata()
            .map_err(|e| spawn_io("inspect jail boot copy", e))?;
        if actual.uid() != uid
            || actual.gid() != gid
            || actual.mode() & 0o7777 != mode
            || !actual.is_file()
            || actual.nlink() != 1
        {
            return Err(VmError::Spawn(
                "jail boot copy ownership or mode mismatch".into(),
            ));
        }
        Ok(())
    }

    let uid = runtime.jailer_uid;
    let gid = runtime.jailer_gid;
    if matches!(uid, 0 | u32::MAX) || matches!(gid, 0 | u32::MAX) {
        return Err(VmError::Spawn(
            "invalid unprivileged jail boot owner".into(),
        ));
    }
    let jail_path = reservation
        .jail_dir
        .as_ref()
        .ok_or_else(|| VmError::Spawn("jail reservation required".into()))?;
    let jail_parent = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(jail_path)
        .map_err(|e| spawn_io("open owned jail directory", e))?;
    let parent_meta = jail_parent
        .metadata()
        .map_err(|e| spawn_io("inspect owned jail directory", e))?;
    if parent_meta.uid() != unsafe { libc::geteuid() } || parent_meta.mode() & 0o022 != 0 {
        return Err(VmError::Spawn(
            "untrusted jail reservation directory".into(),
        ));
    }
    // The root must be new. Stock jailer accepts a precreated root and sets
    // its own root directory ownership before dropping privileges.
    if unsafe { libc::mkdirat(jail_parent.as_raw_fd(), c"root".as_ptr(), 0o700) } != 0 {
        return Err(spawn_io(
            "create exclusive jail root",
            std::io::Error::last_os_error(),
        ));
    }
    let jail = open_child(
        &jail_parent,
        c"root",
        libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        0,
    )
    .map_err(|e| spawn_io("open exclusive jail root", e))?;
    let root_meta = jail
        .metadata()
        .map_err(|e| spawn_io("inspect exclusive jail root", e))?;
    if root_meta.uid() != unsafe { libc::geteuid() } || root_meta.mode() & 0o022 != 0 {
        return Err(VmError::Spawn("untrusted exclusive jail root".into()));
    }
    copy_owned(kernel, &jail, c"vmlinux", uid, gid, 0o400)?;
    copy_owned(rootfs, &jail, c"rootfs.ext4", uid, gid, 0o600)?;
    Ok((PathBuf::from("/vmlinux"), PathBuf::from("/rootfs.ext4")))
}

#[cfg(not(target_os = "linux"))]
fn copy_jail_boot_artifacts(
    _runtime: &RuntimeSection,
    _reservation: &SpawnReservation,
    _kernel: &Path,
    _rootfs: &Path,
) -> Result<(PathBuf, PathBuf), VmError> {
    Err(VmError::Spawn(
        "Firecracker jail boot preparation requires Linux".into(),
    ))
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
    let gateway = gateway_addr(&runtime.overlay_cidr).map_err(stage(Stage::IpAllocation))?;
    let prefix = ip_pool.prefix_bits();
    let (reservation, jail_id, tap) =
        SpawnReservation::acquire(runtime, vm_id).map_err(stage(Stage::VmOwnership))?;
    let vm_dir = &reservation.vm_dir;
    let mut guest_ip = None;
    let mut tap_created = false;
    let mut child: Option<Child> = None;
    let mut api_socket = PathBuf::new();

    let result: Result<(), VmError> = (|| {
        let (kernel_arg, rootfs_arg) = if runtime.use_jailer {
            copy_jail_boot_artifacts(runtime, &reservation, kernel, rootfs)
                .map_err(stage(Stage::BootCopy))?
        } else {
            (kernel.to_path_buf(), rootfs.to_path_buf())
        };
        net::validate_new_tap(&runtime.bridge_name, &tap).map_err(stage(Stage::TapValidation))?;
        ensure_nat_egress(&runtime.overlay_cidr).map_err(stage(Stage::NatSetup))?;
        let ip = ip_pool.allocate().map_err(stage(Stage::IpAllocation))?;
        guest_ip = Some(ip);
        reservation
            .bind_lease(ip)
            .map_err(stage(Stage::LeaseBinding))?;
        net::create_tap(&runtime.bridge_name, &tap).map_err(stage(Stage::TapCreate))?;
        tap_created = true;
        net::configure_tap(&runtime.bridge_name, &tap).map_err(stage(Stage::TapConfigure))?;

        if runtime.use_jailer {
            let (c, sock) = spawn_jailer(runtime, &jail_id).map_err(stage(Stage::Launcher))?;
            child = Some(c);
            api_socket = sock;
        } else {
            api_socket = vm_dir.join("firecracker.sock");
            child = Some(
                spawn_plain_firecracker(runtime, &api_socket).map_err(stage(Stage::Launcher))?,
            );
        }

        wait_for_api_socket(child.as_mut().expect("child started"), &api_socket)?;

        let client = FirecrackerClient::new(&api_socket);
        client
            .configure_machine(vcpu, mem_mib)
            .map_err(stage(Stage::MachineConfig))?;
        let boot_args = static_ip_boot_arg(ip, gateway, prefix);
        client
            .set_boot_source(&kernel_arg, &boot_args)
            .map_err(stage(Stage::BootSource))?;
        client
            .attach_rootfs(&rootfs_arg)
            .map_err(stage(Stage::RootfsAttach))?;
        let mac = net::guest_mac(vm_id);
        client
            .attach_tap(&tap, &mac)
            .map_err(stage(Stage::NetworkAttach))?;
        client.start().map_err(stage(Stage::VmStart))?;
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
            let mut failure = err.failure();
            failure.rollback_incomplete = true;
            return Err(
                VmError::Spawn(format!("{err}; rollback incomplete: {cleanup}"))
                    .with_failure(failure),
            );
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

    #[cfg(target_os = "linux")]
    fn boot_fixture(dir: &TempDir) -> (RuntimeSection, PathBuf, PathBuf) {
        use std::os::unix::fs::PermissionsExt;

        let kernel = dir.path().join("vmlinux.host");
        let rootfs = dir.path().join("rootfs.host");
        std::fs::write(&kernel, b"kernel-bytes").unwrap();
        std::fs::write(&rootfs, b"rootfs-bytes").unwrap();
        std::fs::set_permissions(&kernel, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::set_permissions(&rootfs, std::fs::Permissions::from_mode(0o600)).unwrap();
        let mut runtime = fixture_runtime(dir, true);
        let uid = unsafe { libc::geteuid() };
        let gid = unsafe { libc::getegid() };
        runtime.jailer_uid = if uid == 0 { 65534 } else { uid };
        runtime.jailer_gid = if gid == 0 { 65534 } else { gid };
        (runtime, kernel, rootfs)
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn copies_boot_artifacts_into_exclusive_jail_root() {
        use std::os::unix::fs::MetadataExt;

        let dir = TempDir::new().unwrap();
        let (runtime, kernel, rootfs) = boot_fixture(&dir);
        let (reservation, jail_id, _) = SpawnReservation::acquire(&runtime, "vmid42").unwrap();
        let (k_arg, r_arg) =
            copy_jail_boot_artifacts(&runtime, &reservation, &kernel, &rootfs).unwrap();
        assert_eq!(k_arg, PathBuf::from("/vmlinux"));
        assert_eq!(r_arg, PathBuf::from("/rootfs.ext4"));
        let jail_root = jail_tree(&runtime, &jail_id).join("root");
        for (source, name, contents, mode) in [
            (&kernel, "vmlinux", b"kernel-bytes".as_slice(), 0o400),
            (&rootfs, "rootfs.ext4", b"rootfs-bytes".as_slice(), 0o600),
        ] {
            let copy = jail_root.join(name);
            let source_meta = std::fs::metadata(source).unwrap();
            let meta = std::fs::metadata(&copy).unwrap();
            assert_ne!(
                (source_meta.dev(), source_meta.ino()),
                (meta.dev(), meta.ino())
            );
            assert_eq!(
                (meta.uid(), meta.gid(), meta.mode() & 0o7777, meta.nlink()),
                (runtime.jailer_uid, runtime.jailer_gid, mode, 1)
            );
            assert_eq!(source_meta.mode() & 0o7777, 0o600);
            assert_eq!(std::fs::read(&copy).unwrap(), contents);
            assert_eq!(std::fs::read(source).unwrap(), contents);
        }
        assert!(copy_jail_boot_artifacts(&runtime, &reservation, &kernel, &rootfs).is_err());
        assert_eq!(
            std::fs::read(jail_root.join("vmlinux")).unwrap(),
            b"kernel-bytes"
        );
        reservation.clean_dirs().unwrap();
        assert!(kernel.exists() && rootfs.exists());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn boot_copy_failure_rolls_back_without_network_or_source_mutation() {
        use std::os::unix::fs::{symlink, MetadataExt};

        let dir = TempDir::new().unwrap();
        let (runtime, kernel, rootfs) = boot_fixture(&dir);
        let pool = IpPool::open("10.42.0.0/24", dir.path().join("leases")).unwrap();
        let link = dir.path().join("source-link");
        symlink(&rootfs, &link).unwrap();
        let original = std::fs::metadata(&rootfs).unwrap();
        let (reservation, _, tap) = SpawnReservation::acquire(&runtime, "badcopy").unwrap();
        // Kernel copied first, second source is refused, no network acquired.
        assert!(copy_jail_boot_artifacts(&runtime, &reservation, &kernel, &link).is_err());
        rollback_spawn(&reservation, &pool, None, &tap, false, None, |_| {
            panic!("no TAP acquired")
        })
        .unwrap();
        assert!(!reservation.vm_dir.exists());
        assert!(!reservation.tap_claim.exists());
        assert!(!reservation.jail_dir.unwrap().exists());
        let actual = std::fs::metadata(&rootfs).unwrap();
        assert_eq!(
            (
                original.ino(),
                original.uid(),
                original.gid(),
                original.mode()
            ),
            (actual.ino(), actual.uid(), actual.gid(), actual.mode())
        );
        assert_eq!(std::fs::read(&rootfs).unwrap(), b"rootfs-bytes");
        assert!(std::fs::symlink_metadata(&link)
            .unwrap()
            .file_type()
            .is_symlink());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn actual_spawn_refuses_invalid_boot_copy_before_host_acquisition() {
        use std::os::unix::fs::symlink;
        let dir = TempDir::new().unwrap();
        let (mut runtime, kernel, rootfs) = boot_fixture(&dir);
        // Impossible bridge name: even a regression reaching net validation
        // cannot create a TAP or NAT rule against a real interface.
        runtime.bridge_name = "invalid/bridge".into();
        let pool = IpPool::open("10.42.0.0/24", dir.path().join("leases")).unwrap();
        let link = dir.path().join("rootfs-link");
        symlink(&rootfs, &link).unwrap();
        let error =
            spawn_vm(&runtime, &pool, "badsource", &kernel, &link, 1, 512, 8080).unwrap_err();
        assert!(error.to_string().contains("open boot artifact"), "{error}");
        assert_eq!(
            error.failure(),
            InstanceFailure::new(Stage::BootCopy, Reason::OperationFailed)
        );
        assert!(!runtime.state_dir.join("vms/badsource").exists());
        assert!(!runtime
            .state_dir
            .join("taps")
            .read_dir()
            .unwrap()
            .any(|_| true));
        assert!(!jail_tree(&runtime, "badsource").exists());
        assert!(!dir.path().join("leases").exists());
        assert_eq!(std::fs::read(&kernel).unwrap(), b"kernel-bytes");
        assert_eq!(std::fs::read(&rootfs).unwrap(), b"rootfs-bytes");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn unprivileged_copy_fails_closed_for_different_owner() {
        let uid = unsafe { libc::geteuid() };
        if uid == 0 {
            // Distinct ownership success is tested separately on the hosted
            // disposable root runner; root can legitimately transfer ownership.
            return;
        }
        let dir = TempDir::new().unwrap();
        let (mut runtime, kernel, rootfs) = boot_fixture(&dir);
        runtime.jailer_uid = if uid == 65534 { 65533 } else { 65534 };
        // No privileged network operation is involved.
        let pool = IpPool::open("10.42.0.0/24", dir.path().join("leases")).unwrap();
        runtime.bridge_name = "invalid/bridge".into();
        let error =
            spawn_vm(&runtime, &pool, "badowner", &kernel, &rootfs, 1, 512, 8080).unwrap_err();
        assert!(
            error.to_string().contains("set jail boot copy owner"),
            "{error}"
        );
        assert!(!runtime.state_dir.join("vms/badowner").exists());
        assert!(!runtime
            .state_dir
            .join("taps")
            .read_dir()
            .unwrap()
            .any(|_| true));
        assert!(!jail_tree(&runtime, "badowner").exists());
        assert!(!dir.path().join("leases").exists());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn refuses_existing_jail_root_symlink_and_invalid_owner() {
        use std::os::unix::fs::symlink;

        let dir = TempDir::new().unwrap();
        let (mut runtime, kernel, rootfs) = boot_fixture(&dir);
        let (reservation, _, _) = SpawnReservation::acquire(&runtime, "foreignroot").unwrap();
        let foreign = dir.path().join("foreign");
        std::fs::create_dir(&foreign).unwrap();
        std::fs::write(foreign.join("vmlinux"), b"preserve").unwrap();
        let jail_root = reservation.jail_dir.as_ref().unwrap().join("root");
        symlink(&foreign, &jail_root).unwrap();
        assert!(copy_jail_boot_artifacts(&runtime, &reservation, &kernel, &rootfs).is_err());
        assert_eq!(std::fs::read(foreign.join("vmlinux")).unwrap(), b"preserve");
        assert!(!foreign.join("rootfs.ext4").exists());
        std::fs::remove_file(&jail_root).unwrap();
        runtime.jailer_uid = u32::MAX;
        assert!(copy_jail_boot_artifacts(&runtime, &reservation, &kernel, &rootfs).is_err());
        assert!(!jail_root.exists());
        runtime.jailer_uid = 0;
        assert!(copy_jail_boot_artifacts(&runtime, &reservation, &kernel, &rootfs).is_err());
        assert!(!jail_root.exists());
        reservation.clean_dirs().unwrap();
    }

    // A separate hosted runner test exercises a genuinely distinct owner,
    // without KVM, network configuration, jailer, or system directory changes.
    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "requires root on a disposable qualification runner"]
    fn distinct_jail_owner_can_read_kernel_and_write_only_private_rootfs() {
        use std::os::unix::fs::{chown, MetadataExt, PermissionsExt};
        use std::os::unix::process::CommandExt;

        assert_eq!(unsafe { libc::geteuid() }, 0);
        let dir = TempDir::new().unwrap();
        let (runtime, kernel, rootfs) = boot_fixture(&dir);
        let (reservation, _, _) = SpawnReservation::acquire(&runtime, "distinctowner").unwrap();
        copy_jail_boot_artifacts(&runtime, &reservation, &kernel, &rootfs).unwrap();
        let jail_root = reservation.jail_dir.as_ref().unwrap().join("root");
        assert_ne!(
            std::fs::metadata(&kernel).unwrap().uid(),
            runtime.jailer_uid
        );
        // Reproduce the pinned jailer's final root ownership and traversal
        // under our disposable scratch only. No chroot or actual guest.
        for path in [
            dir.path(),
            &runtime.jailer_chroot_base,
            &runtime.jailer_chroot_base.join("firecracker"),
            reservation.jail_dir.as_ref().unwrap(),
        ] {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o711)).unwrap();
        }
        chown(
            &jail_root,
            Some(runtime.jailer_uid),
            Some(runtime.jailer_gid),
        )
        .unwrap();
        std::fs::set_permissions(&jail_root, std::fs::Permissions::from_mode(0o700)).unwrap();
        let status = Command::new("/bin/sh")
            .arg("-ec")
            .arg(r#"test "$(cat "$1")" = kernel-bytes; test ! -w "$1"; printf append >> "$2"; test ! -r "$3"; test ! -w "$4""#)
            .arg("sh")
            .arg(jail_root.join("vmlinux"))
            .arg(jail_root.join("rootfs.ext4"))
            .arg(&kernel)
            .arg(&rootfs)
            .uid(runtime.jailer_uid)
            .gid(runtime.jailer_gid)
            .status()
            .unwrap();
        assert!(status.success());
        assert_eq!(
            std::fs::read(jail_root.join("rootfs.ext4")).unwrap(),
            b"rootfs-bytesappend"
        );
        assert_eq!(std::fs::read(&rootfs).unwrap(), b"rootfs-bytes");
        reservation.clean_dirs().unwrap();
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
    fn invalid_spawn_ownership_reports_stage_before_host_acquisition() {
        let dir = TempDir::new().unwrap();
        let runtime = fixture_runtime(&dir, false);
        let leases = dir.path().join("leases.json");
        let pool = IpPool::open("10.42.0.0/24", &leases).unwrap();
        let err = spawn_vm(
            &runtime,
            &pool,
            "invalid/id",
            &dir.path().join("unused-kernel"),
            &dir.path().join("unused-rootfs"),
            1,
            512,
            8080,
        )
        .unwrap_err();
        assert_eq!(
            err.failure(),
            InstanceFailure::new(Stage::VmOwnership, Reason::OperationFailed)
        );
        assert!(!leases.exists());
        assert!(!runtime.state_dir.exists());
    }

    #[cfg(unix)]
    #[test]
    fn launcher_exit_before_owned_socket_has_bounded_diagnostic() {
        let dir = TempDir::new().unwrap();
        for (script, code, signal) in [
            ("exit 17", Some(17), None),
            ("kill -TERM $$", None, Some(15)),
        ] {
            let mut child = Command::new("/bin/sh")
                .args(["-c", script])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let failure = wait_for_api_socket(&mut child, &dir.path().join("unused.sock"))
                .unwrap_err()
                .failure();
            assert_eq!(failure.stage, Stage::ApiSocketWait);
            assert_eq!(failure.reason, Reason::ProcessExited);
            assert_eq!(failure.exit_code, code);
            assert_eq!(failure.signal, signal);
            assert!(!failure.rollback_incomplete);
            stop_owned_child(&mut child).unwrap();
            assert!(child.try_wait().unwrap().is_some());
        }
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
