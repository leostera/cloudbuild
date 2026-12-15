use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail};
use cloudbuild_protocol::RelPath;

/// Tool supported by the transparent PATH shim (`~/.cloudbuild/shims/<tool>`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShimmedTool {
    Cargo,
    Bun,
    Vite,
    Vp,
}

impl ShimmedTool {
    pub const ALL: &[Self] = &[Self::Cargo, Self::Bun, Self::Vite, Self::Vp];

    pub fn from_argv0(arg0: &str) -> Option<Self> {
        let stem = Path::new(arg0).file_stem()?.to_str()?;
        Self::parse(stem)
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.to_ascii_lowercase().as_str() {
            "cargo" => Some(Self::Cargo),
            "bun" => Some(Self::Bun),
            "vite" => Some(Self::Vite),
            "vp" => Some(Self::Vp),
            _ => None,
        }
    }

    pub fn program_name(self) -> &'static str {
        match self {
            Self::Cargo => "cargo",
            Self::Bun => "bun",
            Self::Vite => "vite",
            Self::Vp => "vp",
        }
    }

    pub fn binary_name(self) -> &'static str {
        if cfg!(windows) {
            match self {
                Self::Cargo => "cargo.exe",
                Self::Bun => "bun.exe",
                Self::Vite => "vite.exe",
                Self::Vp => "vp.exe",
            }
        } else {
            self.program_name()
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteDecision {
    Remote {
        fetch_artifacts: bool,
        preserve_dirs: Vec<RelPath>,
        artifact_dirs: Vec<RelPath>,
    },
    LocalPassthrough,
}

fn env_bypassed() -> bool {
    for var in ["CLOUDBUILD", "CARGO_CLOUD"] {
        if let Ok(mode) = std::env::var(var)
            && matches!(mode.as_str(), "0" | "false" | "local" | "off")
        {
            return true;
        }
    }
    false
}

/// Classify a Cargo invocation into remote execution vs local passthrough.
pub fn classify_cargo_args(args: &[String]) -> RouteDecision {
    if env_bypassed() {
        return RouteDecision::LocalPassthrough;
    }
    classify_cargo_args_pure(args)
}

/// Classify any shimmed tool invocation (`cargo`, `bun`, `vite`).
pub fn classify_tool_args(tool: ShimmedTool, args: &[String]) -> RouteDecision {
    if env_bypassed() {
        return RouteDecision::LocalPassthrough;
    }
    classify_tool_args_pure(tool, args)
}

pub fn classify_tool_args_pure(tool: ShimmedTool, args: &[String]) -> RouteDecision {
    match tool {
        ShimmedTool::Cargo => classify_cargo_args_pure(args),
        ShimmedTool::Bun => classify_bun_args_pure(args),
        ShimmedTool::Vite => classify_vite_args_pure(args),
        ShimmedTool::Vp => classify_vp_args_pure(args),
    }
}

/// Pure Vite+ (`vp`) command router:
/// - `vp build`, `vp pack` -> Remote (fetches `dist/`, preserves `node_modules` & `.vite`)
/// - `vp test`, `vp check`, `vp lint`, `vp run` -> Remote
/// - `vp dev`, `vp preview`, `vp fmt`, `vp install`, `--version` -> Local
pub fn classify_vp_args_pure(args: &[String]) -> RouteDecision {
    let preserve = vec![
        RelPath::parse("node_modules").expect("valid rel path"),
        RelPath::parse(".vite").expect("valid rel path"),
    ];
    let dist = vec![RelPath::parse("dist").expect("valid rel path")];

    let Some(cmd) = args
        .iter()
        .find(|a| !a.starts_with('-'))
        .map(String::as_str)
    else {
        return RouteDecision::LocalPassthrough;
    };

    match cmd {
        "build" | "pack" => RouteDecision::Remote {
            fetch_artifacts: true,
            preserve_dirs: preserve,
            artifact_dirs: dist,
        },
        "test" | "check" | "lint" | "run" => RouteDecision::Remote {
            fetch_artifacts: false,
            preserve_dirs: preserve,
            artifact_dirs: Vec::new(),
        },
        _ => RouteDecision::LocalPassthrough,
    }
}

/// Pure Cargo command router (ignoring process environment overrides).
pub fn classify_cargo_args_pure(args: &[String]) -> RouteDecision {
    let Some(subcmd) = extract_cargo_subcommand(args) else {
        return RouteDecision::LocalPassthrough;
    };

    match subcmd {
        "build" | "b" => RouteDecision::Remote {
            fetch_artifacts: true,
            preserve_dirs: Vec::new(),
            artifact_dirs: Vec::new(),
        },
        "check" | "c" | "clippy" | "test" | "t" | "bench" | "doc" | "nextest" | "rustc" => {
            RouteDecision::Remote {
                fetch_artifacts: false,
                preserve_dirs: Vec::new(),
                artifact_dirs: Vec::new(),
            }
        }
        _ => RouteDecision::LocalPassthrough,
    }
}

/// If the Cargo command was wrapped via `cargo gc <subcmd> ...` (e.g. from `cargo-gc`),
/// strip the leading `gc` wrapper token so remote peers without `cargo-gc` installed
/// (Linux / Cloudflare Containers) can execute the underlying Cargo command directly.
pub fn unwrap_cargo_gc_args(args: &[String]) -> Vec<String> {
    let mut i = 0;
    while i < args.len() {
        let arg = args[i].as_str();
        if i == 0 && arg.starts_with('+') {
            i += 1;
            continue;
        }
        if matches!(arg, "-C" | "--color" | "--config" | "-Z" | "--explain") {
            i += 2;
            continue;
        }
        if arg.starts_with('-') {
            i += 1;
            continue;
        }
        if arg == "gc" && args.get(i + 1).is_some() {
            let mut out = Vec::with_capacity(args.len().saturating_sub(1));
            out.extend_from_slice(&args[..i]);
            out.extend_from_slice(&args[i + 1..]);
            return out;
        }
        break;
    }
    args.to_vec()
}

/// Pure Bun command router:
/// - `bun run build` / `bun run typecheck` / `bun run check` / `bun run test` -> Remote
/// - `bun test` / `bun build` -> Remote
/// - `bun x vite build` -> Remote
/// - `bun install`, `bun add`, `bun dev`, `bun run dev`, `--version` -> Local
pub fn classify_bun_args_pure(args: &[String]) -> RouteDecision {
    let preserve = vec![RelPath::parse("node_modules").expect("valid rel path")];
    let dist = vec![RelPath::parse("dist").expect("valid rel path")];

    let mut i = 0;
    while i < args.len() {
        let a = args[i].as_str();
        if matches!(a, "--cwd") {
            i += 2;
            continue;
        }
        if a.starts_with('-') {
            return RouteDecision::LocalPassthrough;
        }
        break;
    }

    let Some(cmd) = args.get(i).map(String::as_str) else {
        return RouteDecision::LocalPassthrough;
    };

    match cmd {
        "build" => RouteDecision::Remote {
            fetch_artifacts: true,
            preserve_dirs: preserve,
            artifact_dirs: dist,
        },
        "test" => RouteDecision::Remote {
            fetch_artifacts: false,
            preserve_dirs: preserve,
            artifact_dirs: Vec::new(),
        },
        "run" => {
            let mut j = i + 1;
            while j < args.len() {
                let a = args[j].as_str();
                if matches!(a, "--cwd" | "--filter") {
                    j += 2;
                    continue;
                }
                if a.starts_with('-') {
                    j += 1;
                    continue;
                }
                break;
            }
            match args.get(j).map(String::as_str) {
                Some(script) if script == "build" || script.ends_with(":build") => {
                    RouteDecision::Remote {
                        fetch_artifacts: true,
                        preserve_dirs: preserve,
                        artifact_dirs: dist,
                    }
                }
                Some(script)
                    if matches!(script, "test" | "typecheck" | "check" | "lint")
                        || script.starts_with("test:") =>
                {
                    RouteDecision::Remote {
                        fetch_artifacts: false,
                        preserve_dirs: preserve,
                        artifact_dirs: Vec::new(),
                    }
                }
                _ => RouteDecision::LocalPassthrough,
            }
        }
        "x" => {
            if args.get(i + 1).map(String::as_str) == Some("vite")
                && args.get(i + 2).map(String::as_str) == Some("build")
            {
                RouteDecision::Remote {
                    fetch_artifacts: true,
                    preserve_dirs: preserve,
                    artifact_dirs: dist,
                }
            } else {
                RouteDecision::LocalPassthrough
            }
        }
        _ => RouteDecision::LocalPassthrough,
    }
}

/// Pure Vite command router: offloads `vite build` (fetching `dist/`), keeps dev/preview local.
pub fn classify_vite_args_pure(args: &[String]) -> RouteDecision {
    let Some(first) = args.first().map(String::as_str) else {
        return RouteDecision::LocalPassthrough;
    };
    if first == "build" {
        RouteDecision::Remote {
            fetch_artifacts: true,
            preserve_dirs: vec![RelPath::parse("node_modules").expect("valid rel path")],
            artifact_dirs: vec![RelPath::parse("dist").expect("valid rel path")],
        }
    } else {
        RouteDecision::LocalPassthrough
    }
}

/// Extract the Cargo subcommand name, skipping leading `+toolchain`, global flags,
/// and an optional `gc` wrapper (`cargo gc test ...`).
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
        if arg == "gc" {
            i += 1;
            continue;
        }
        return Some(arg);
    }
    None
}

/// Default directory for transparent PATH shims (`~/.cloudbuild/shims`).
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

pub fn install_shims(tools: &[ShimmedTool]) -> Result<Vec<PathBuf>> {
    let shim_dir = default_shim_dir()?;
    fs::create_dir_all(&shim_dir)?;
    let current_exe = std::env::current_exe().context("locating cloudbuild executable")?;
    let mut installed = Vec::new();

    for &tool in tools {
        let shim_path = shim_dir.join(tool.binary_name());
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
        installed.push(shim_path);
    }

    Ok(installed)
}

pub fn uninstall_shims(tools: &[ShimmedTool]) -> Result<usize> {
    let shim_dir = default_shim_dir()?;
    let mut removed = 0;
    for &tool in tools {
        let shim_path = shim_dir.join(tool.binary_name());
        if shim_path.symlink_metadata().is_ok() {
            fs::remove_file(&shim_path)?;
            removed += 1;
        }
    }
    Ok(removed)
}

/// Find the real underlying tool binary on `PATH`, skipping our shim directory so we never recurse.
pub fn find_real_tool(tool: ShimmedTool, shim_dir: &Path) -> Result<PathBuf> {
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
        let candidate = dir.join(tool.binary_name());
        if candidate.is_file() {
            if let (Some(me), Ok(cand_canon)) = (&self_canon, fs::canonicalize(&candidate))
                && *me == cand_canon
            {
                continue;
            }
            return Ok(candidate);
        }
    }
    bail!(
        "could not locate real `{}` binary on PATH",
        tool.program_name()
    )
}

fn strip_shim_dirs_from_path(
    path_var: &std::ffi::OsStr,
    tool: ShimmedTool,
    shim_dir: &Path,
    self_canon: Option<&Path>,
) -> std::ffi::OsString {
    let skip_canon = fs::canonicalize(shim_dir).unwrap_or_else(|_| shim_dir.to_path_buf());
    let filtered: Vec<PathBuf> = std::env::split_paths(path_var)
        .filter(|dir| {
            let dir_canon = fs::canonicalize(dir).unwrap_or_else(|_| dir.clone());
            if dir_canon == skip_canon {
                return false;
            }
            if let Some(me) = self_canon {
                let candidate = dir.join(tool.binary_name());
                if candidate.is_file()
                    && let Ok(cand_canon) = fs::canonicalize(&candidate)
                    && cand_canon == me
                {
                    return false;
                }
            }
            true
        })
        .collect();
    std::env::join_paths(filtered).unwrap_or_else(|_| path_var.to_os_string())
}

/// Execute the real local tool binary with identical stdio and exit code.
///
/// Strips `shim_dir` AND any other PATH directory containing a symlink to `cloudbuild`
/// (e.g. `~/.pi/agent/bin/cargo`) from the child `PATH`, and sets `CLOUDBUILD=local` so
/// downstream wrappers (such as `cargo-gc`'s `cargo-shim`) never bounce back into our
/// shim and ping-pong infinitely.
pub fn run_local_tool(tool: ShimmedTool, args: &[String]) -> Result<i32> {
    let shim_dir = default_shim_dir()?;
    let real = find_real_tool(tool, &shim_dir)?;
    let self_canon = std::env::current_exe()
        .ok()
        .and_then(|p| fs::canonicalize(p).ok());
    let mut cmd = Command::new(&real);
    cmd.args(args)
        .env("CLOUDBUILD", "local")
        .env("CARGO_CLOUD", "local");
    if let Some(path_var) = std::env::var_os("PATH") {
        cmd.env(
            "PATH",
            strip_shim_dirs_from_path(&path_var, tool, &shim_dir, self_canon.as_deref()),
        );
    }
    let status = cmd
        .status()
        .with_context(|| format!("spawning local {}", real.display()))?;
    Ok(status.code().unwrap_or(1))
}

pub fn run_local_cargo(args: &[String]) -> Result<i32> {
    run_local_tool(ShimmedTool::Cargo, args)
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
                fetch_artifacts: true,
                preserve_dirs: vec![],
                artifact_dirs: vec![],
            }
        );
        assert_eq!(
            classify_cargo_args_pure(&s(&["+nightly", "check", "--all-targets"])),
            RouteDecision::Remote {
                fetch_artifacts: false,
                preserve_dirs: vec![],
                artifact_dirs: vec![],
            }
        );
        assert_eq!(
            classify_cargo_args_pure(&s(&["gc", "test", "-p", "foo"])),
            RouteDecision::Remote {
                fetch_artifacts: false,
                preserve_dirs: vec![],
                artifact_dirs: vec![],
            }
        );
        assert_eq!(
            unwrap_cargo_gc_args(&s(&["+nightly", "gc", "test", "-p", "foo"])),
            s(&["+nightly", "test", "-p", "foo"])
        );
        assert_eq!(
            classify_cargo_args_pure(&s(&["gc", "--help"])),
            RouteDecision::LocalPassthrough
        );
        assert_eq!(
            classify_cargo_args_pure(&s(&["metadata", "--format-version=1"])),
            RouteDecision::LocalPassthrough
        );
        assert_eq!(
            classify_cargo_args_pure(&s(&["fmt", "--check"])),
            RouteDecision::LocalPassthrough
        );

        // Bun & Vite classification
        assert!(matches!(
            classify_bun_args_pure(&s(&["run", "build"])),
            RouteDecision::Remote {
                fetch_artifacts: true,
                ..
            }
        ));
        assert!(matches!(
            classify_bun_args_pure(&s(&["test"])),
            RouteDecision::Remote {
                fetch_artifacts: false,
                ..
            }
        ));
        assert_eq!(
            classify_bun_args_pure(&s(&["run", "dev"])),
            RouteDecision::LocalPassthrough
        );
        assert_eq!(
            classify_bun_args_pure(&s(&["install"])),
            RouteDecision::LocalPassthrough
        );
        assert!(matches!(
            classify_vite_args_pure(&s(&["build"])),
            RouteDecision::Remote {
                fetch_artifacts: true,
                ..
            }
        ));
        assert_eq!(
            classify_vite_args_pure(&s(&["dev"])),
            RouteDecision::LocalPassthrough
        );
    }
}
