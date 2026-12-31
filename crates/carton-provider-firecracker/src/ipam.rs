use std::collections::HashSet;
use std::net::Ipv4Addr;
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

#[derive(Debug, thiserror::Error)]
pub enum IpamError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("no free addresses in overlay")]
    Exhausted,
    #[error("invalid overlay cidr: {0}")]
    Cidr(String),
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct LeaseFile {
    leases: Vec<String>,
}

#[derive(Debug)]
pub struct IpPool {
    base: Ipv4Addr,
    mask_bits: u8,
    leases_path: std::path::PathBuf,
    inner: Mutex<HashSet<Ipv4Addr>>,
}

impl IpPool {
    pub fn open(
        overlay_cidr: &str,
        leases_path: impl Into<std::path::PathBuf>,
    ) -> Result<Self, IpamError> {
        let (base, mask_bits) = parse_cidr(overlay_cidr)?;
        let pool = Self {
            base,
            mask_bits,
            leases_path: leases_path.into(),
            inner: Mutex::new(HashSet::new()),
        };
        pool.load()?;
        Ok(pool)
    }

    fn load(&self) -> Result<(), IpamError> {
        if !self.leases_path.exists() {
            return Ok(());
        }
        let bytes = std::fs::read(&self.leases_path)?;
        if bytes.is_empty() {
            return Ok(());
        }
        let file: LeaseFile = serde_json::from_slice(&bytes).unwrap_or_default();
        let mut guard = self.inner.lock().expect("ipam lock");
        for s in file.leases {
            if let Ok(addr) = s.parse::<Ipv4Addr>() {
                guard.insert(addr);
            }
        }
        Ok(())
    }

    fn persist(&self, guard: &HashSet<Ipv4Addr>) -> Result<(), IpamError> {
        if let Some(parent) = self.leases_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let leases: Vec<String> = guard.iter().map(|a| a.to_string()).collect();
        let file = LeaseFile { leases };
        let bytes = serde_json::to_vec_pretty(&file).map_err(|e| IpamError::Cidr(e.to_string()))?;
        std::fs::write(&self.leases_path, bytes)?;
        Ok(())
    }

    pub fn allocate(&self) -> Result<Ipv4Addr, IpamError> {
        let host_bits = 32u8.saturating_sub(self.mask_bits);
        let max_hosts = if host_bits >= 32 {
            u32::MAX
        } else {
            (1u32 << host_bits).saturating_sub(1)
        };
        let base_u32 = u32::from(self.base);

        let mut guard = self.inner.lock().expect("ipam lock");
        for offset in 16..max_hosts {
            let candidate = Ipv4Addr::from(base_u32.saturating_add(offset));
            if guard.insert(candidate) {
                self.persist(&guard)?;
                return Ok(candidate);
            }
        }
        Err(IpamError::Exhausted)
    }

    pub fn release(&self, addr: Ipv4Addr) -> Result<(), IpamError> {
        let mut guard = self.inner.lock().expect("ipam lock");
        if guard.remove(&addr) {
            self.persist(&guard)?;
        }
        Ok(())
    }
}

fn parse_cidr(cidr: &str) -> Result<(Ipv4Addr, u8), IpamError> {
    let (addr, bits) = cidr
        .split_once('/')
        .ok_or_else(|| IpamError::Cidr("expected a.b.c.d/n".into()))?;
    let bits: u8 = bits
        .parse()
        .map_err(|_| IpamError::Cidr("mask must be numeric".into()))?;
    let addr: Ipv4Addr = addr
        .parse()
        .map_err(|_| IpamError::Cidr("invalid ipv4".into()))?;
    Ok((addr, bits))
}

pub fn gateway_addr(overlay_cidr: &str) -> Result<Ipv4Addr, IpamError> {
    let (base, _) = parse_cidr(overlay_cidr)?;
    let octets = base.octets();
    Ok(Ipv4Addr::new(octets[0], octets[1], octets[2], 1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn allocate_and_release_persist() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("leases.json");
        let pool = IpPool::open("10.42.0.0/16", &path).unwrap();
        let a = pool.allocate().unwrap();
        assert_eq!(a.octets()[0], 10);
        assert_eq!(a.octets()[1], 42);
        drop(pool);
        let pool2 = IpPool::open("10.42.0.0/16", &path).unwrap();
        let b = pool2.allocate().unwrap();
        assert_ne!(a, b);
        pool2.release(a).unwrap();
    }
}
