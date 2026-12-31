use std::net::Ipv4Addr;
use std::process::Command;

#[derive(Debug, thiserror::Error)]
pub enum NetError {
    #[error("command failed: {0}")]
    Command(String),
    #[error("{0}")]
    Other(String),
}

pub fn ensure_tap(bridge: &str, tap: &str) -> Result<(), NetError> {
    if !tap_exists(tap)? {
        run_cmd("ip", &["tuntap", "add", "dev", tap, "mode", "tap"])?;
    }
    run_cmd("ip", &["link", "set", tap, "up"])?;
    if bridge_up(bridge)? {
        let _ = run_cmd("ip", &["link", "set", tap, "master", bridge]);
    }
    Ok(())
}

pub fn delete_tap(tap: &str) -> Result<(), NetError> {
    if tap_exists(tap)? {
        let _ = run_cmd("ip", &["link", "del", tap]);
    }
    Ok(())
}

pub fn ensure_nat_egress(overlay_cidr: &str) -> Result<(), NetError> {
    // Best-effort: operators may manage nftables globally on nodes.
    let table = "inet carton";
    let chain = "carton_postrouting";
    let _ = run_cmd("nft", &["add", "table", table]);
    let _ = run_cmd(
        "nft",
        &[
            "add",
            "chain",
            table,
            chain,
            "{ type nat hook postrouting priority 100; }",
        ],
    );
    let rule = format!("ip saddr {overlay_cidr} masquerade");
    let _ = run_cmd("nft", &["add", "rule", table, chain, &rule]);
    Ok(())
}

fn tap_exists(tap: &str) -> Result<bool, NetError> {
    Ok(PathExists::check(&format!("/sys/class/net/{tap}")))
}

fn bridge_up(bridge: &str) -> Result<bool, NetError> {
    Ok(PathExists::check(&format!("/sys/class/net/{bridge}")))
}

struct PathExists;

impl PathExists {
    fn check(path: &str) -> bool {
        std::path::Path::new(path).exists()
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

pub fn static_ip_boot_arg(guest: Ipv4Addr, gateway: Ipv4Addr) -> String {
    format!(
        "console=ttyS0 reboot=k panic=1 pci=off rw ip={}::{}:255.255.255.0::eth0:off",
        guest, gateway
    )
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
