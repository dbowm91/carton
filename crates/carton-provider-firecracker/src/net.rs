use std::net::Ipv4Addr;
use std::process::Command;

use sha2::{Digest, Sha256};

#[derive(Debug, Clone, thiserror::Error)]
pub enum NetError {
    #[error("command failed: {0}")]
    Command(String),
    #[error("{0}")]
    Other(String),
}

const IFNAMSIZ: usize = 15;

pub fn validate_new_tap(bridge: &str, tap: &str) -> Result<(), NetError> {
    validate_new_tap_with(bridge, tap, tap_exists)
}

fn validate_new_tap_with(
    bridge: &str,
    tap: &str,
    present: impl Fn(&str) -> Result<bool, NetError>,
) -> Result<(), NetError> {
    validate_ifname(tap)?;
    if !present(bridge)? {
        return Err(NetError::Other(format!(
            "bridge {bridge} is not present; create it before spawning VMs"
        )));
    }
    if present(tap)? {
        return Err(NetError::Other("refusing existing TAP".into()));
    }
    Ok(())
}

/// Create a new TAP, refusing any already present interface. Configure only
/// after the caller has recorded successful acquisition. The per-TAP durable
/// reservation coordinates Carton attempts sharing the same state directory.
pub fn create_tap(bridge: &str, tap: &str) -> Result<(), NetError> {
    create_tap_with(bridge, tap, tap_exists, || {
        run_cmd("ip", &["tuntap", "add", "dev", tap, "mode", "tap"])
    })
}

fn create_tap_with(
    bridge: &str,
    tap: &str,
    present: impl Fn(&str) -> Result<bool, NetError>,
    create: impl FnOnce() -> Result<(), NetError>,
) -> Result<(), NetError> {
    validate_new_tap_with(bridge, tap, present)?;
    create()
}

pub fn configure_tap(bridge: &str, tap: &str) -> Result<(), NetError> {
    run_cmd("ip", &["link", "set", tap, "up"])?;
    run_cmd("ip", &["link", "set", tap, "master", bridge])?;
    Ok(())
}

pub fn delete_tap(tap: &str) -> Result<(), NetError> {
    if tap_exists(tap)? {
        run_cmd("ip", &["link", "del", tap])?;
    }
    Ok(())
}

pub fn ensure_nat_egress(overlay_cidr: &str) -> Result<(), NetError> {
    let table = "inet carton";
    let chain = "carton_postrouting";
    if nat_rule_exists(table, chain, overlay_cidr)? {
        return Ok(());
    }
    run_cmd("nft", &["add", "table", table]).or_else(|e| accept_exists(&e))?;
    run_cmd(
        "nft",
        &[
            "add",
            "chain",
            table,
            chain,
            "{ type nat hook postrouting priority 100; }",
        ],
    )
    .or_else(|e| accept_exists(&e))?;
    let rule = format!("ip saddr {overlay_cidr} masquerade");
    run_cmd("nft", &["add", "rule", table, chain, &rule])?;
    Ok(())
}

fn nat_rule_exists(table: &str, chain: &str, overlay_cidr: &str) -> Result<bool, NetError> {
    let output = Command::new("nft")
        .args(["list", "chain", table, chain])
        .output()
        .map_err(|e| NetError::Command(format!("spawn nft: {e}")))?;
    if !output.status.success() {
        return Ok(false);
    }
    let text = String::from_utf8_lossy(&output.stdout);
    Ok(text.contains(overlay_cidr) && text.contains("masquerade"))
}

fn accept_exists(err: &NetError) -> Result<(), NetError> {
    let NetError::Command(msg) = err else {
        return Err(err.clone());
    };
    if msg.contains("exists") || msg.contains("File exists") {
        Ok(())
    } else {
        Err(err.clone())
    }
}

fn validate_ifname(name: &str) -> Result<(), NetError> {
    if name.is_empty() || name.len() >= IFNAMSIZ {
        return Err(NetError::Other(format!(
            "interface name `{name}` must be 1..{IFNAMSIZ} chars"
        )));
    }
    Ok(())
}

/// `tap-` + 8 hex chars (IFNAMSIZ-safe); hashes the full vm id.
pub fn tap_name_for_vm(vm_id: &str) -> String {
    let digest = Sha256::digest(vm_id.as_bytes());
    format!("tap-{}", hex::encode(&digest[..4]))
}

pub fn static_ip_boot_arg(guest: Ipv4Addr, gateway: Ipv4Addr, prefix_len: u8) -> String {
    let mask = ipv4_netmask(prefix_len);
    format!("console=ttyS0 reboot=k panic=1 pci=off rw ip={guest}::{gateway}:{mask}::eth0:off")
}

pub fn ipv4_netmask(prefix_len: u8) -> Ipv4Addr {
    if prefix_len == 0 {
        return Ipv4Addr::UNSPECIFIED;
    }
    let bits = prefix_len.min(32);
    let mask = if bits == 32 {
        u32::MAX
    } else {
        u32::MAX << (32 - bits)
    };
    Ipv4Addr::from(mask)
}

pub fn guest_mac(vm_id: &str) -> String {
    let mut hash: u32 = 0;
    for b in vm_id.as_bytes() {
        hash = hash.wrapping_mul(31).wrapping_add(u32::from(*b));
    }
    format!(
        "02:FC:{:02x}:{:02x}:{:02x}:{:02x}",
        (hash >> 24) as u8,
        (hash >> 16) as u8,
        (hash >> 8) as u8,
        hash as u8,
    )
}

fn tap_exists(tap: &str) -> Result<bool, NetError> {
    path_present(&format!("/sys/class/net/{tap}"))
}

fn path_present(path: &str) -> Result<bool, NetError> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(NetError::Other(format!("inspect interface: {e}"))),
    }
}

fn run_cmd(bin: &str, args: &[&str]) -> Result<(), NetError> {
    let output = Command::new(bin)
        .args(args)
        .output()
        .map_err(|e| NetError::Command(format!("spawn {bin}: {e}")))?;
    if output.status.success() {
        Ok(())
    } else {
        let stderr = String::from_utf8_lossy(&output.stderr);
        Err(NetError::Command(format!(
            "{bin} {} -> {}",
            args.join(" "),
            stderr.trim()
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tap_name_within_ifnamsiz() {
        let name = tap_name_for_vm("inst_very_long_instance_id_0123456789abcdef");
        assert!(name.len() < IFNAMSIZ);
        assert!(name.starts_with("tap-"));
    }

    #[test]
    fn create_tap_refuses_present_or_uncertain_interface_without_command() {
        let bridge = "carton0";
        let tap = "tap-1234abcd";
        for present in [true, false] {
            let result = create_tap_with(
                bridge,
                tap,
                |name| Ok(name == bridge && present || name == tap),
                || panic!("existing or missing bridge must not create TAP"),
            );
            assert!(result.is_err());
        }
        assert!(create_tap_with(
            bridge,
            tap,
            |_| Err(NetError::Other("synthetic stat failure".into())),
            || panic!("uncertain interface must not create TAP")
        )
        .is_err());
        assert!(create_tap_with(bridge, tap, |name| Ok(name == bridge), || Ok(())).is_ok());
    }

    #[test]
    fn netmask_from_prefix() {
        assert_eq!(ipv4_netmask(16), Ipv4Addr::new(255, 255, 0, 0));
        assert_eq!(ipv4_netmask(24), Ipv4Addr::new(255, 255, 255, 0));
    }
}
