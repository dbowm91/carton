#[cfg(target_os = "linux")]
pub fn kvm_available() -> bool {
    use std::fs::OpenOptions;
    use std::os::unix::fs::OpenOptionsExt;

    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_CLOEXEC)
        .open("/dev/kvm")
        .is_ok()
}

#[cfg(not(target_os = "linux"))]
pub fn kvm_available() -> bool {
    false
}
