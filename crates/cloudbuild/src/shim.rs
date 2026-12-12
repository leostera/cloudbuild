use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteDecision {
    Remote { fetch_artifacts: bool },
    LocalPassthrough,
}

/// Classify a Cargo invocation into remote execution vs local passthrough.
///
/// Only heavy build/check/test subcommands are routed remotely; metadata, formatting,
/// dependency inspection, and cargo-cloud itself stay local so IDEs (`rust-analyzer`)
/// and scripts keep working seamlessly.
pub fn classify_cargo_args(args: &[String]) -> RouteDecision {
    for var in ["CLOUDBUILD", "CARGO_CLOUD"] {
        if let Ok(mode) = std::env::var(var)
            && matches!(mode.as_str(), "0" | "false" | "local" | "off")
        {
            return RouteDecision::LocalPassthrough;
        }
    }
    classify_cargo_args_pure(args)
}

/// Pure command router (ignoring process environment overrides).
pub fn classify_cargo_args_pure(args: &[String]) -> RouteDecision {
    let Some(subcmd) = extract_cargo_subcommand(args) else {
        return RouteDecision::LocalPassthrough;
    };

    match subcmd {
        "build" | "b" => RouteDecision::Remote {
            fetch_artifacts: true,
        },
        "check" | "c" | "clippy" | "test" | "t" | "bench" | "doc" | "nextest" | "rustc" => {
            RouteDecision::Remote {
                fetch_artifacts: false,
            }
        }
        _ => RouteDecision::LocalPassthrough,
    }
}

/// Extract the Cargo subcommand name, skipping leading `+toolchain` and global flags.
pub fn extract_cargo_subcommand(args: &[String]) -> Option<&str> {
    let mut i = 0;
    while i < args.len() {
        let arg = args[i].as_str();
        if i == 0 && arg.starts_with('+') {
            i += 1;
            continue;
        }
        if matches!(arg, "--version" | "-V" | "--help" | "-h" | "--list") {
            return None;
        }
        if matches!(arg, "-C" | "--color" | "--config" | "-Z" | "--explain") {
            i += 2;
            continue;
        }
        if arg.starts_with('-') {
            i += 1;
            continue;
        }
        return Some(arg);
    }
    None
}

/// Default directory for the transparent `cargo` PATH shim (`~/.cloudbuild/shims`).
pub fn default_shim_dir() -> Result<PathBuf> {
    if let Ok(dir) = std::env::var("CLOUDBUILD_SHIM_DIR")
        && !dir.is_empty()
    {
        return Ok(PathBuf::from(dir));
    }
    let home = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .context("HOME / USERPROFILE not set")?;
    Ok(PathBuf::from(home).join(".cloudbuild").join("shims"))
}

pub fn shim_binary_name() -> &'static str {
    if cfg!(windows) { "cargo.exe" } else { "cargo" }
}

pub fn install_shim() -> Result<PathBuf> {
    let shim_dir = default_shim_dir()?;
    fs::create_dir_all(&shim_dir)?;
    let shim_path = shim_dir.join(shim_binary_name());
    let current_exe = std::env::current_exe().context("locating cargo-cloud executable")?;

    if shim_path.symlink_metadata().is_ok() {
        fs::remove_file(&shim_path)
            .with_context(|| format!("replacing existing shim {}", shim_path.display()))?;
    }

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&current_exe, &shim_path).with_context(|| {
            format!(
                "creating symlink {} -> {}",
                shim_path.display(),
                current_exe.display()
            )
        })?;
    }
    #[cfg(not(unix))]
    {
        fs::copy(&current_exe, &shim_path).with_context(|| {
            format!(
                "copying {} to {}",
                current_exe.display(),
                shim_path.display()
            )
        })?;
    }

    Ok(shim_path)
}

pub fn uninstall_shim() -> Result<bool> {
    let shim_dir = default_shim_dir()?;
    let shim_path = shim_dir.join(shim_binary_name());
    if shim_path.symlink_metadata().is_ok() {
        fs::remove_file(&shim_path)?;
        return Ok(true);
    }
    Ok(false)
}

/// Find the real `cargo` binary on `PATH`, skipping our shim directory so we never recurse.
pub fn find_real_cargo(shim_dir: &Path) -> Result<PathBuf> {
    let path_var = std::env::var_os("PATH").unwrap_or_default();
    let skip_canon = fs::canonicalize(shim_dir).unwrap_or_else(|_| shim_dir.to_path_buf());
    let self_canon = std::env::current_exe()
        .ok()
        .and_then(|p| fs::canonicalize(p).ok());

    for dir in std::env::split_paths(&path_var) {
        let dir_canon = fs::canonicalize(&dir).unwrap_or_else(|_| dir.clone());
        if dir_canon == skip_canon {
            continue;
        }
        let candidate = dir.join(shim_binary_name());
        if candidate.is_file() {
            if let (Some(me), Ok(cand_canon)) = (&self_canon, fs::canonicalize(&candidate))
                && *me == cand_canon
            {
                continue;
            }
            return Ok(candidate);
        }
    }
    bail!("could not locate real `cargo` binary on PATH")
}

/// Execute the real local `cargo` binary with identical stdio and exit code.
pub fn run_local_cargo(args: &[String]) -> Result<i32> {
    let shim_dir = default_shim_dir()?;
    let real_cargo = find_real_cargo(&shim_dir)?;
    let status = Command::new(&real_cargo)
        .args(args)
        .status()
        .with_context(|| format!("spawning local cargo {}", real_cargo.display()))?;
    Ok(status.code().unwrap_or(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(items: &[&str]) -> Vec<String> {
        items.iter().map(|v| (*v).to_owned()).collect()
    }

    #[test]
    fn classifies_remote_and_local_commands() {
        assert_eq!(
            classify_cargo_args_pure(&s(&["build", "--release"])),
            RouteDecision::Remote {
                fetch_artifacts: true
            }
        );
        assert_eq!(
            classify_cargo_args_pure(&s(&["+nightly", "check", "--all-targets"])),
            RouteDecision::Remote {
                fetch_artifacts: false
            }
        );
        assert_eq!(
            classify_cargo_args_pure(&s(&["test", "-p", "foo"])),
            RouteDecision::Remote {
                fetch_artifacts: false
            }
        );
        assert_eq!(
            classify_cargo_args_pure(&s(&["metadata", "--format-version=1"])),
            RouteDecision::LocalPassthrough
        );
        assert_eq!(
            classify_cargo_args_pure(&s(&["fmt", "--check"])),
            RouteDecision::LocalPassthrough
        );
        assert_eq!(
            classify_cargo_args_pure(&s(&["cloud", "ping"])),
            RouteDecision::LocalPassthrough
        );
        assert_eq!(
            classify_cargo_args_pure(&s(&["--version"])),
            RouteDecision::LocalPassthrough
        );
    }
}
