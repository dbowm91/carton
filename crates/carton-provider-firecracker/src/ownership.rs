//! Exclusive on-disk spawn reservations. Presence means occupied, not live.
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::{self, Write};
use std::net::Ipv4Addr;
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::path::{Path, PathBuf};

use carton_config::RuntimeSection;

use crate::net::tap_name_for_vm;
use crate::vm::{jail_tree, VmError};

pub(crate) fn jail_id_for_vm(vm_id: &str) -> Result<String, VmError> {
    if let Some(body) = vm_id.strip_prefix("inst_") {
        if body.len() == 32
            && body
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Ok(format!("inst{body}"));
        }
    } else if !vm_id.is_empty()
        && vm_id.len() <= 64
        && vm_id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        && !vm_id
            .strip_prefix("inst")
            .is_some_and(|body| body.len() == 32 && body.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        // Direct harness labels such as "smoke" must not alias controller IDs.
        return Ok(vm_id.to_owned());
    }
    Err(VmError::Spawn("noncanonical VM id".into()))
}

pub(crate) fn spawn_io(operation: &str, e: io::Error) -> VmError {
    VmError::Spawn(format!("{operation}: {e}"))
}

fn trusted_directory(path: &Path) -> Result<(), VmError> {
    let metadata =
        fs::symlink_metadata(path).map_err(|e| spawn_io("inspect runtime directory", e))?;
    if !metadata.file_type().is_dir() {
        return Err(VmError::Spawn(
            "runtime path is not a real directory".into(),
        ));
    }
    #[cfg(unix)]
    if metadata.mode() & 0o022 != 0 {
        return Err(VmError::Spawn(
            "runtime directory is writable by others".into(),
        ));
    }
    Ok(())
}

fn create_private_directory(path: &Path, recursive: bool) -> Result<(), VmError> {
    let mut builder = DirBuilder::new();
    builder.recursive(recursive);
    #[cfg(unix)]
    builder.mode(0o700);
    builder
        .create(path)
        .map_err(|e| spawn_io("reserve directory", e))
}

/// Configured ancestors belong to the operator; reject symlinks or writable
/// directories at the configured root and managed children.
fn ensure_root(path: &Path, recursive: bool) -> Result<(), VmError> {
    match fs::symlink_metadata(path) {
        Ok(_) => trusted_directory(path),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            // Another provider may have created the shared root.
            if let Err(err) = create_private_directory(path, recursive) {
                if trusted_directory(path).is_err() {
                    return Err(err);
                }
            }
            trusted_directory(path)
        }
        Err(e) => Err(spawn_io("inspect runtime root", e)),
    }
}

fn create_marker(path: &Path, value: &str) -> Result<(), VmError> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|e| spawn_io("create ownership marker", e))?;
    file.write_all(value.as_bytes())
        .and_then(|()| file.sync_all())
        .map_err(|e| spawn_io("write ownership marker", e))
}

fn verify_marker(path: &Path, value: &str) -> Result<(), VmError> {
    let meta = fs::symlink_metadata(path).map_err(|e| spawn_io("inspect ownership marker", e))?;
    if !meta.file_type().is_file() || meta.len() != value.len() as u64 {
        return Err(VmError::Spawn("ownership marker mismatch".into()));
    }
    let bytes = fs::read(path).map_err(|e| spawn_io("read ownership marker", e))?;
    if bytes != value.as_bytes() {
        return Err(VmError::Spawn("ownership marker mismatch".into()));
    }
    Ok(())
}

#[derive(Debug)]
pub(crate) struct SpawnReservation {
    pub vm_dir: PathBuf,
    pub jail_dir: Option<PathBuf>,
    pub tap_claim: PathBuf,
}

impl SpawnReservation {
    pub(crate) fn acquire(
        runtime: &RuntimeSection,
        vm_id: &str,
    ) -> Result<(Self, String, String), VmError> {
        let jail_id = jail_id_for_vm(vm_id)?;
        let tap = tap_name_for_vm(vm_id);
        if runtime.use_jailer {
            let executable = fs::canonicalize(&runtime.firecracker_bin)
                .map_err(|e| spawn_io("resolve jailer executable", e))?;
            if executable.file_name().and_then(|name| name.to_str()) != Some("firecracker") {
                return Err(VmError::Spawn(
                    "unexpected jailer executable basename".into(),
                ));
            }
        }
        // Even a switch to plain mode must not reuse an extant old jail.
        // Do not create or mutate any jail path in the plain profile.
        if !runtime.use_jailer {
            match fs::symlink_metadata(jail_tree(runtime, &jail_id)) {
                Ok(_) => return Err(VmError::Spawn("refusing existing jail".into())),
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(spawn_io("inspect previous jail", e)),
            }
        }
        ensure_root(&runtime.state_dir, true)?;
        let vm_root = runtime.state_dir.join("vms");
        let tap_root = runtime.state_dir.join("taps");
        ensure_root(&vm_root, false)?;
        ensure_root(&tap_root, false)?;
        let jail_dir = if runtime.use_jailer {
            ensure_root(&runtime.jailer_chroot_base, true)?;
            ensure_root(&runtime.jailer_chroot_base.join("firecracker"), false)?;
            Some(jail_tree(runtime, &jail_id))
        } else {
            None
        };
        let vm_dir = vm_root.join(&jail_id);
        let tap_claim = tap_root.join(&tap);
        // Never reuse an existing leaf, even after provider restart.
        create_private_directory(&vm_dir, false)?;
        if let Err(err) = create_private_directory(&tap_claim, false) {
            let _ = fs::remove_dir(&vm_dir);
            return Err(err);
        }
        if let Err(err) = create_marker(&tap_claim.join("owner"), &jail_id) {
            let _ = fs::remove_dir_all(&tap_claim);
            let _ = fs::remove_dir(&vm_dir);
            return Err(err);
        }
        if let Some(jail) = &jail_dir {
            if let Err(err) = create_private_directory(jail, false) {
                let _ = fs::remove_dir_all(&tap_claim);
                let _ = fs::remove_dir(&vm_dir);
                return Err(err);
            }
        }
        Ok((
            Self {
                vm_dir,
                jail_dir,
                tap_claim,
            },
            jail_id,
            tap,
        ))
    }

    pub(crate) fn bind_lease(&self, guest_ip: Ipv4Addr) -> Result<(), VmError> {
        create_marker(&self.tap_claim.join("lease"), &guest_ip.to_string())
    }

    pub(crate) fn verify_existing(
        runtime: &RuntimeSection,
        tap: &str,
        jail_id: &str,
        guest_ip: Ipv4Addr,
    ) -> Result<Self, VmError> {
        if jail_id.is_empty()
            || jail_id.len() > 64
            || !jail_id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
            || tap.len() != 12
            || !tap.starts_with("tap-")
            || !tap.as_bytes()[4..]
                .iter()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return Err(VmError::Spawn("invalid teardown identity".into()));
        }
        let vm_root = runtime.state_dir.join("vms");
        let tap_root = runtime.state_dir.join("taps");
        trusted_directory(&runtime.state_dir)?;
        trusted_directory(&vm_root)?;
        trusted_directory(&tap_root)?;
        let vm_dir = vm_root.join(jail_id);
        let tap_claim = tap_root.join(tap);
        trusted_directory(&vm_dir)?;
        trusted_directory(&tap_claim)?;
        verify_marker(&tap_claim.join("owner"), jail_id)?;
        verify_marker(&tap_claim.join("lease"), &guest_ip.to_string())?;
        let jail_dir = if runtime.use_jailer {
            trusted_directory(&runtime.jailer_chroot_base)?;
            trusted_directory(&runtime.jailer_chroot_base.join("firecracker"))?;
            let jail = jail_tree(runtime, jail_id);
            trusted_directory(&jail)?;
            Some(jail)
        } else {
            None
        };
        Ok(Self {
            vm_dir,
            jail_dir,
            tap_claim,
        })
    }

    pub(crate) fn clean_dirs(&self) -> Result<(), VmError> {
        if let Some(jail) = &self.jail_dir {
            fs::remove_dir_all(jail).map_err(|e| spawn_io("remove owned jail", e))?;
        }
        fs::remove_dir_all(&self.vm_dir).map_err(|e| spawn_io("remove owned VM directory", e))?;
        fs::remove_dir_all(&self.tap_claim).map_err(|e| spawn_io("remove owned TAP claim", e))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn runtime(dir: &TempDir, use_jailer: bool) -> RuntimeSection {
        let exe = dir.path().join("firecracker");
        fs::write(&exe, b"not executable").unwrap();
        RuntimeSection {
            state_dir: dir.path().join("state"),
            jailer_chroot_base: dir.path().join("chroot"),
            firecracker_bin: exe,
            use_jailer,
            ..Default::default()
        }
    }

    #[test]
    fn canonical_controller_id_replay_claims_once_and_rejects_alias() {
        let d = TempDir::new().unwrap();
        let runtime = runtime(&d, false);
        let id = "inst_0123456789abcdef0123456789abcdef";
        let (reservation, jail_id, _) = SpawnReservation::acquire(&runtime, id).unwrap();
        assert_eq!(jail_id, "inst0123456789abcdef0123456789abcdef");
        let sentinel = reservation.vm_dir.join("old-vm");
        fs::write(&sentinel, b"keep").unwrap();
        // Independent acquire simulates a fresh provider process.
        assert!(SpawnReservation::acquire(&runtime.clone(), id).is_err());
        assert!(SpawnReservation::acquire(&runtime, &jail_id).is_err());
        assert_eq!(fs::read(sentinel).unwrap(), b"keep");
    }

    #[test]
    fn simultaneous_claim_has_one_winner() {
        let d = TempDir::new().unwrap();
        let runtime = runtime(&d, false);
        let barrier = std::sync::Barrier::new(2);
        let wins = std::thread::scope(|scope| {
            let a = scope.spawn(|| {
                barrier.wait();
                SpawnReservation::acquire(&runtime, "same").is_ok()
            });
            let b = scope.spawn(|| {
                barrier.wait();
                SpawnReservation::acquire(&runtime, "same").is_ok()
            });
            usize::from(a.join().unwrap()) + usize::from(b.join().unwrap())
        });
        assert_eq!(wins, 1);
    }

    #[test]
    fn invalid_ids_refused_before_state_creation() {
        let d = TempDir::new().unwrap();
        let runtime = runtime(&d, false);
        for id in [
            "",
            "../",
            "inst_",
            "inst_bad",
            "a-b",
            "INST123",
            "inst0123456789abcdef0123456789abcdef",
        ] {
            assert!(SpawnReservation::acquire(&runtime, id).is_err());
            assert!(!runtime.state_dir.exists());
        }
    }

    #[test]
    fn existing_jail_and_tap_claim_not_removed() {
        let d = TempDir::new().unwrap();
        let runtime = runtime(&d, true);
        let jail = jail_tree(&runtime, "existing");
        fs::create_dir_all(&jail).unwrap();
        fs::write(jail.join("sentinel"), b"keep").unwrap();
        assert!(SpawnReservation::acquire(&runtime, "existing").is_err());
        assert_eq!(fs::read(jail.join("sentinel")).unwrap(), b"keep");
        let plain = RuntimeSection {
            use_jailer: false,
            ..runtime.clone()
        };
        assert!(SpawnReservation::acquire(&plain, "existing").is_err());
        assert_eq!(fs::read(jail.join("sentinel")).unwrap(), b"keep");
        assert!(!runtime.state_dir.join("vms/existing").exists());
        let claim = runtime
            .state_dir
            .join("taps")
            .join(tap_name_for_vm("existing"));
        fs::create_dir(&claim).unwrap();
        fs::write(claim.join("sentinel"), b"keep").unwrap();
        assert!(SpawnReservation::acquire(&runtime, "existing").is_err());
        assert_eq!(fs::read(claim.join("sentinel")).unwrap(), b"keep");
        assert!(!runtime.state_dir.join("vms/existing").exists());
    }

    #[test]
    fn noncanonical_executable_basename_refused_before_reservation() {
        let d = TempDir::new().unwrap();
        let mut runtime = runtime(&d, true);
        let wrong = d.path().join("not-firecracker");
        fs::write(&wrong, b"not executable").unwrap();
        runtime.firecracker_bin = wrong;
        assert!(SpawnReservation::acquire(&runtime, "smoke").is_err());
        assert!(!runtime.state_dir.exists());
        assert!(!runtime.jailer_chroot_base.exists());
    }

    #[cfg(unix)]
    #[test]
    fn dangling_jail_or_tap_claim_symlink_is_not_reused_or_removed() {
        use std::os::unix::fs::symlink;
        let d = TempDir::new().unwrap();
        let runtime = runtime(&d, true);
        let foreign = d.path().join("not-created");
        let jail = jail_tree(&runtime, "existing");
        fs::create_dir_all(jail.parent().unwrap()).unwrap();
        symlink(&foreign, &jail).unwrap();
        assert!(SpawnReservation::acquire(&runtime, "existing").is_err());
        assert!(fs::symlink_metadata(&jail)
            .unwrap()
            .file_type()
            .is_symlink());
        assert!(!foreign.exists());
        let claim = runtime
            .state_dir
            .join("taps")
            .join(tap_name_for_vm("existing"));
        symlink(&foreign, &claim).unwrap();
        assert!(SpawnReservation::acquire(&runtime, "existing").is_err());
        assert!(fs::symlink_metadata(&claim)
            .unwrap()
            .file_type()
            .is_symlink());
        assert!(fs::symlink_metadata(&jail)
            .unwrap()
            .file_type()
            .is_symlink());
        assert!(!foreign.exists());
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_root_or_leaf_refused_without_following() {
        use std::os::unix::fs::symlink;
        let d = TempDir::new().unwrap();
        let runtime = runtime(&d, false);
        let foreign = d.path().join("foreign");
        fs::create_dir(&foreign).unwrap();
        fs::write(foreign.join("sentinel"), b"keep").unwrap();
        symlink(&foreign, &runtime.state_dir).unwrap();
        assert!(SpawnReservation::acquire(&runtime, "refuse").is_err());
        assert!(!foreign.join("vms").exists());
        fs::remove_file(&runtime.state_dir).unwrap();
        fs::create_dir_all(runtime.state_dir.join("vms")).unwrap();
        symlink(&foreign, runtime.state_dir.join("vms/refuse")).unwrap();
        assert!(SpawnReservation::acquire(&runtime, "refuse").is_err());
        assert_eq!(fs::read(foreign.join("sentinel")).unwrap(), b"keep");
    }
}
