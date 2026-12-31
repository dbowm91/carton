use std::path::Path;

use serde::Serialize;

#[derive(Debug, thiserror::Error)]
pub enum FcApiError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("http: {0}")]
    Http(String),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
}

pub struct FirecrackerClient {
    socket_path: std::path::PathBuf,
}

impl FirecrackerClient {
    pub fn new(socket_path: impl Into<std::path::PathBuf>) -> Self {
        Self {
            socket_path: socket_path.into(),
        }
    }

    pub fn configure_machine(&self, vcpu: u32, mem_mib: u32) -> Result<(), FcApiError> {
        #[derive(Serialize)]
        struct Machine {
            vcpu_count: u32,
            mem_size_mib: u32,
        }
        self.put(
            "/machine-config",
            &Machine {
                vcpu_count: vcpu,
                mem_size_mib: mem_mib,
            },
        )
    }

    pub fn set_boot_source(&self, kernel: &Path, boot_args: &str) -> Result<(), FcApiError> {
        #[derive(Serialize)]
        struct Boot {
            kernel_image_path: String,
            boot_args: String,
        }
        self.put(
            "/boot-source",
            &Boot {
                kernel_image_path: kernel.display().to_string(),
                boot_args: boot_args.to_string(),
            },
        )
    }

    pub fn attach_rootfs(&self, path: &Path) -> Result<(), FcApiError> {
        #[derive(Serialize)]
        struct Drive {
            drive_id: &'static str,
            path_on_host: String,
            is_root_device: bool,
            is_read_only: bool,
        }
        self.put(
            "/drives/rootfs",
            &Drive {
                drive_id: "rootfs",
                path_on_host: path.display().to_string(),
                is_root_device: true,
                is_read_only: false,
            },
        )
    }

    pub fn attach_tap(&self, tap: &str, guest_mac: &str) -> Result<(), FcApiError> {
        #[derive(Serialize)]
        struct Net {
            iface_id: &'static str,
            host_dev_name: String,
            guest_mac: String,
        }
        self.put(
            "/network-interfaces/eth0",
            &Net {
                iface_id: "eth0",
                host_dev_name: tap.to_string(),
                guest_mac: guest_mac.to_string(),
            },
        )
    }

    pub fn start(&self) -> Result<(), FcApiError> {
        #[derive(Serialize)]
        struct Action {
            action_type: &'static str,
        }
        self.put(
            "/actions",
            &Action {
                action_type: "InstanceStart",
            },
        )
    }

    fn put<T: Serialize>(&self, path: &str, body: &T) -> Result<(), FcApiError> {
        let payload = serde_json::to_vec(body)?;
        unix_json_put(&self.socket_path, "PUT", path, &payload)
    }
}

fn unix_json_put(
    socket: &Path,
    method: &str,
    path: &str,
    payload: &[u8],
) -> Result<(), FcApiError> {
    use std::io::{Read, Write};
    use std::os::unix::net::UnixStream;

    let mut stream = UnixStream::connect(socket)?;
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    stream.write_all(request.as_bytes())?;
    stream.write_all(payload)?;

    let mut acc = Vec::with_capacity(256);
    let mut chunk = [0u8; 512];
    loop {
        let n = stream.read(&mut chunk).map_err(FcApiError::Io)?;
        if n == 0 {
            break;
        }
        acc.extend_from_slice(&chunk[..n]);
        if acc.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
        if acc.len() > 16 * 1024 {
            return Err(FcApiError::Http("response headers too large".into()));
        }
    }
    let text = String::from_utf8_lossy(&acc);
    let status_line = text.lines().next().unwrap_or("");
    if !status_line.contains(" 204 ") && !status_line.contains(" 200 ") {
        return Err(FcApiError::Http(format!(
            "firecracker {method} {path}: {status_line}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::os::unix::net::UnixListener;
    use std::thread;
    use tempfile::TempDir;

    #[test]
    fn unix_put_stops_after_response_headers() {
        let dir = TempDir::new().unwrap();
        let sock = dir.path().join("fc.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        let sock_path = sock.clone();
        thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf);
            stream
                .write_all(
                    b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\nthis body is ignored",
                )
                .expect("write");
        });
        unix_json_put(&sock_path, "PUT", "/machine-config", b"{}").expect("put");
    }
}
