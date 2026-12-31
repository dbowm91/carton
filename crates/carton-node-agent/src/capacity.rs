use carton_config::NodeConfig;

pub fn heartbeat_capacity(cfg: &NodeConfig) -> (u32, u32) {
    let total_vcpu = cfg.capacity.vcpu_override.unwrap_or_else(host_vcpu_count);
    let total_mem_mb = cfg
        .capacity
        .mem_mb_override
        .unwrap_or_else(host_mem_total_mb);
    let vcpu_free = total_vcpu.saturating_sub(cfg.capacity.reserve_vcpu);
    let mem_mb_free = total_mem_mb.saturating_sub(cfg.capacity.reserve_mem_mb);
    (vcpu_free, mem_mb_free)
}

fn host_vcpu_count() -> u32 {
    std::thread::available_parallelism()
        .map(|n| n.get() as u32)
        .unwrap_or(1)
        .max(1)
}

fn host_mem_total_mb() -> u32 {
    #[cfg(target_os = "linux")]
    {
        read_linux_memtotal_kb()
            .map(|kb| (kb / 1024).max(512) as u32)
            .unwrap_or(16_384)
    }
    #[cfg(not(target_os = "linux"))]
    {
        16_384
    }
}

#[cfg(target_os = "linux")]
fn read_linux_memtotal_kb() -> Option<u64> {
    let text = std::fs::read_to_string("/proc/meminfo").ok()?;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            let kb = rest.split_whitespace().next()?.parse().ok()?;
            return Some(kb);
        }
    }
    None
}
