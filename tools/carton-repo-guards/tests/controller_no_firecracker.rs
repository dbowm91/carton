use std::fs;
use std::path::{Path, PathBuf};

#[test]
fn controller_api_crate_has_no_firecracker_dependency() {
    let manifest = workspace_root().join("crates/carton-controller-api/Cargo.toml");
    let text = fs::read_to_string(manifest).expect("read manifest");
    assert!(
        !text.contains("firecracker") && !text.contains("carton-provider-firecracker"),
        "controller API must not depend on Firecracker directly"
    );
}

#[test]
fn only_synvoid_crate_names_agent_paths() {
    let synvoid_lib = workspace_root().join("crates/carton-synvoid/src");
    let mut found_elsewhere = false;
    for entry in walkdir::WalkDir::new(workspace_root().join("crates")) {
        let entry = entry.expect("walk");
        if entry.path().extension().is_none_or(|e| e != "rs") {
            continue;
        }
        let path = entry.path();
        if path.starts_with(&synvoid_lib) {
            continue;
        }
        let body = fs::read_to_string(path).unwrap_or_default();
        if body.contains("/api/agent/sites") {
            found_elsewhere = true;
            eprintln!("unexpected agent path in {}", path.display());
        }
    }
    assert!(
        !found_elsewhere,
        "agent URL paths belong in carton-synvoid only"
    );
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("workspace root")
        .to_path_buf()
}
