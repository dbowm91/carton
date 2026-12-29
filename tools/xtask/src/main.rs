use std::process::{Command, ExitStatus};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let positional: Vec<&str> = args
        .iter()
        .filter(|a| !a.starts_with('-'))
        .map(String::as_str)
        .collect();

    let result = match positional.first().copied() {
        Some("verify") => run_verify(),
        Some("help") | Some("--help") | Some("-h") => {
            print_help();
            Ok(())
        }
        Some(cmd) => Err(format!("unknown command `{cmd}`")),
        None => {
            print_help();
            Ok(())
        }
    };

    if let Err(err) = result {
        eprintln!("error: {err}");
        std::process::exit(1);
    }
}

fn run_verify() -> Result<(), String> {
    run("cargo", &["fmt", "--all", "--", "--check"])?;
    run(
        "cargo",
        &[
            "clippy",
            "--workspace",
            "--all-targets",
            "--profile",
            "ci",
            "--",
            "-D",
            "warnings",
        ],
    )?;
    if have_deny() {
        run("cargo", &["deny", "check"])?;
    } else {
        eprintln!("note: cargo-deny not installed; skipping deny check");
    }
    run("cargo", &["check", "--workspace", "--profile", "ci"])?;
    run("cargo", &["test", "--workspace", "--profile", "ci"])?;
    run(
        "cargo",
        &["test", "-p", "carton-repo-guards", "--profile", "ci"],
    )?;
    Ok(())
}

fn have_deny() -> bool {
    Command::new("cargo")
        .args(["deny", "--version"])
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

fn run(bin: &str, args: &[&str]) -> Result<(), String> {
    eprintln!("+ {bin} {}", args.join(" "));
    let status = Command::new(bin)
        .args(args)
        .status()
        .map_err(|e| format!("failed to spawn {bin}: {e}"))?;
    check_status(bin, status)
}

fn check_status(bin: &str, status: ExitStatus) -> Result<(), String> {
    if status.success() {
        Ok(())
    } else {
        Err(format!("`{bin}` exited with {status}"))
    }
}

fn print_help() {
    println!(
        "\
cargo xtask verify — fmt, clippy, deny (if installed), check, tests, repo-guards"
    );
}
