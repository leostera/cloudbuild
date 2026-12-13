//! Built-in tool recipes (RFD0002): which command to intercept, which files and environment
//! probes determine the result, which directory to cache, and what to fix after mounting.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail};

/// How a recipe's cached directory depends on the machine, beyond its key files.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Probe {
    /// `node -p process.versions.modules`: native add-ons are built per Node ABI.
    NodeAbi,
    /// The interpreter `uv` selects: its cache tag and platform (`cpython-312 macosx-14.0-arm64`).
    Python,
}

/// Work done before the real install on a miss, so the result can be shared.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Prepare {
    Nothing,
    /// Create `.venv` with `uv venv --relocatable` so console scripts use relative paths.
    RelocatableVenv,
}

/// Work done after mounting a hit, inside the mount's copy-on-write layer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AfterMount {
    Nothing,
    /// Point the venv at the local interpreter with `uv venv --allow-existing --relocatable`.
    RelinkInterpreter,
}

/// One supported tool.
#[derive(Debug)]
pub struct Recipe {
    pub tool: &'static str,
    /// Subcommands that, with only `allowed_flags`, mean "install exactly what the lockfile says".
    pub subcommands: &'static [&'static str],
    pub allowed_flags: &'static [&'static str],
    /// Lockfiles, in order of preference; the first one present keys the tree.
    pub key_files: &'static [&'static str],
    pub probe: Probe,
    pub output_dir: &'static str,
    pub prepare: Prepare,
    pub after_mount: AfterMount,
    /// The install also writes `node_modules` into workspace members, which are cached with the
    /// root tree (RFD0005).
    pub workspaces: bool,
}

/// Part of every key: bump it whenever what a tree holds changes meaning, so clients never mount
/// a tree laid out for another version. 3: trees carry workspace members (0.3).
pub const KEY_SCHEMA: &str = "3";

const NODE_FLAGS: &[&str] = &["--frozen-lockfile", "--prefer-offline", "--ignore-scripts"];

pub const RECIPES: &[Recipe] = &[
    Recipe {
        tool: "pnpm",
        subcommands: &["install", "i"],
        allowed_flags: NODE_FLAGS,
        key_files: &["pnpm-lock.yaml"],
        probe: Probe::NodeAbi,
        output_dir: "node_modules",
        prepare: Prepare::Nothing,
        after_mount: AfterMount::Nothing,
        workspaces: true,
    },
    Recipe {
        tool: "bun",
        subcommands: &["install", "i"],
        allowed_flags: NODE_FLAGS,
        key_files: &["bun.lock", "bun.lockb"],
        probe: Probe::NodeAbi,
        output_dir: "node_modules",
        prepare: Prepare::Nothing,
        after_mount: AfterMount::Nothing,
        workspaces: true,
    },
    Recipe {
        tool: "npm",
        subcommands: &["ci", "install", "i"],
        allowed_flags: &["--prefer-offline", "--ignore-scripts"],
        key_files: &["package-lock.json"],
        probe: Probe::NodeAbi,
        output_dir: "node_modules",
        prepare: Prepare::Nothing,
        after_mount: AfterMount::Nothing,
        workspaces: true,
    },
    Recipe {
        tool: "uv",
        subcommands: &["sync"],
        allowed_flags: &["--frozen", "--locked"],
        key_files: &["uv.lock"],
        probe: Probe::Python,
        output_dir: ".venv",
        prepare: Prepare::RelocatableVenv,
        after_mount: AfterMount::RelinkInterpreter,
        workspaces: false,
    },
];

pub fn recipe_for(tool: &str) -> Result<&'static Recipe> {
    RECIPES.iter().find(|r| r.tool == tool).with_context(|| {
        let known: Vec<_> = RECIPES.iter().map(|r| r.tool).collect();
        format!(
            "unknown tool `{tool}`; supported tools: {}",
            known.join(", ")
        )
    })
}

/// What a probe found: the value that goes into the key, and the interpreter it used (Python).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProbeResult {
    pub value: String,
    pub interpreter: Option<PathBuf>,
}

/// A computed cache key: `<tool>-<os>-<arch>-<hash16>` plus what produced it.
#[derive(Clone, Debug)]
pub struct CacheKey {
    pub name: String,
    pub key_file: PathBuf,
    pub probe: ProbeResult,
}

/// Runs `program args…` in `cwd` and returns trimmed stdout, or `None` if it fails.
fn output_of(program: &Path, args: &[&str], cwd: &Path) -> Option<String> {
    let out = Command::new(program)
        .args(args)
        .current_dir(cwd)
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8(out.stdout).ok()?.trim().to_owned();
    (!text.is_empty()).then_some(text)
}

/// Runs the recipe's probe. `find` resolves a tool name to its real binary (skipping shims).
/// Returns `None` when the tool's own runtime is missing, so the install should pass through.
pub fn run_probe(
    probe: Probe,
    project_dir: &Path,
    find: &dyn Fn(&str) -> Option<PathBuf>,
) -> Option<ProbeResult> {
    match probe {
        Probe::NodeAbi => {
            let value = find("node")
                .and_then(|node| output_of(&node, &["-p", "process.versions.modules"], project_dir))
                .map_or_else(|| "no-node".to_owned(), |abi| format!("node-abi-{abi}"));
            Some(ProbeResult {
                value,
                interpreter: None,
            })
        }
        Probe::Python => {
            let uv = find("uv")?;
            let interpreter = PathBuf::from(output_of(&uv, &["python", "find"], project_dir)?);
            let tag = output_of(
                &interpreter,
                &[
                    "-c",
                    "import sys, sysconfig; print(sys.implementation.cache_tag, sysconfig.get_platform())",
                ],
                project_dir,
            )?;
            Some(ProbeResult {
                value: tag,
                interpreter: Some(interpreter),
            })
        }
    }
}

/// Computes the key from the first key file present and the probe result.
pub fn cache_key(
    recipe: &Recipe,
    project_dir: &Path,
    probe: ProbeResult,
) -> Result<Option<CacheKey>> {
    for name in recipe.key_files {
        let path = project_dir.join(name);
        if !path.is_file() {
            continue;
        }
        let bytes = fs::read(&path).with_context(|| format!("read {}", path.display()))?;
        let mut hasher = blake3::Hasher::new();
        hasher.update(KEY_SCHEMA.as_bytes());
        hasher.update(&[0]);
        hasher.update(name.as_bytes());
        hasher.update(&[0]);
        hasher.update(&bytes);
        hasher.update(&[0]);
        hasher.update(probe.value.as_bytes());
        let hex = hasher.finalize().to_hex();
        let key = format!(
            "{}-{}-{}-{}",
            recipe.tool,
            std::env::consts::OS,
            std::env::consts::ARCH,
            &hex[..16]
        );
        return Ok(Some(CacheKey {
            name: key,
            key_file: path,
            probe,
        }));
    }
    Ok(None)
}

/// Whether a venv was created relocatable (`relocatable = true` in `pyvenv.cfg`).
pub fn venv_is_relocatable(venv: &Path) -> bool {
    fs::read_to_string(venv.join("pyvenv.cfg"))
        .map(|cfg| {
            cfg.lines().any(|line| {
                let mut kv = line.splitn(2, '=');
                kv.next().map(str::trim) == Some("relocatable")
                    && kv.next().map(str::trim) == Some("true")
            })
        })
        .unwrap_or(false)
}

/// Runs the recipe's preparation before the real install. Returns whether the result may be
/// published (a venv that was not created relocatable is kept local).
pub fn prepare(
    recipe: &Recipe,
    project_dir: &Path,
    key: &CacheKey,
    uv: Option<&Path>,
) -> Result<bool> {
    match recipe.prepare {
        Prepare::Nothing => Ok(true),
        Prepare::RelocatableVenv => {
            let venv = project_dir.join(recipe.output_dir);
            if venv.exists() {
                return Ok(venv_is_relocatable(&venv));
            }
            let uv = uv.context("uv not found on PATH")?;
            let mut cmd = Command::new(uv);
            cmd.args(["venv", "--relocatable", "--quiet"])
                .current_dir(project_dir);
            if let Some(python) = &key.probe.interpreter {
                cmd.arg("--python").arg(python);
            }
            cmd.arg(recipe.output_dir);
            let status = cmd.status().context("run `uv venv --relocatable`")?;
            if !status.success() {
                bail!("`uv venv --relocatable` exited with {status}");
            }
            Ok(true)
        }
    }
}

/// Runs the recipe's fixup after a hit was mounted at `project_dir/output_dir`.
pub fn after_mount(
    recipe: &Recipe,
    project_dir: &Path,
    key: &CacheKey,
    uv: Option<&Path>,
) -> Result<()> {
    match recipe.after_mount {
        AfterMount::Nothing => Ok(()),
        AfterMount::RelinkInterpreter => {
            let uv = uv.context("uv not found on PATH")?;
            let mut cmd = Command::new(uv);
            cmd.args(["venv", "--allow-existing", "--relocatable", "--quiet"])
                .current_dir(project_dir);
            if let Some(python) = &key.probe.interpreter {
                cmd.arg("--python").arg(python);
            }
            cmd.arg(recipe.output_dir);
            let status = cmd.status().context("run `uv venv --allow-existing`")?;
            if !status.success() {
                bail!("`uv venv --allow-existing` exited with {status}");
            }
            Ok(())
        }
    }
}

/// The POSIX shim for a recipe: intercepts bare installs and runs the real tool otherwise.
pub fn shim_script(recipe: &Recipe, cloudcache_bin: &str) -> String {
    let tool = recipe.tool;
    let subcommands = recipe.subcommands.join("|");
    let flags = recipe.allowed_flags.join("|");
    format!(
        r#"#!/bin/sh
# Transparent CloudCache shim for {tool} (RFD0002).
# Intercepts `{tool} {subcommands}` with only lockfile-respecting flags ({flags}) when
# CLOUDCACHE_DISABLE is unset; execs the real `{tool}` directly for everything else.
set -e
SHIM_DIR="$(cd "$(dirname "$0")" && pwd)"
CLEAN_PATH="$(printf '%s' "$PATH" | tr ':' '\n' | grep -Fxv "$SHIM_DIR" | paste -sd ':' -)"
REAL_BIN="$(PATH="$CLEAN_PATH" command -v {tool})"

if [ -z "${{CLOUDCACHE_DISABLE:-}}" ] && [ "$#" -ge 1 ]; then
  case "$1" in
    {subcommands})
      INTERCEPT=1
      first=1
      for arg in "$@"; do
        if [ "$first" -eq 1 ]; then first=0; continue; fi
        case "$arg" in
          {flags}) ;;
          *) INTERCEPT=0 ;;
        esac
      done
      if [ "$INTERCEPT" -eq 1 ]; then
        PATH="$CLEAN_PATH" CLOUDCACHE_SHIM_DIR="$SHIM_DIR" exec "{cloudcache_bin}" sync --tool {tool} -- "$@"
      fi
      ;;
  esac
fi

exec "$REAL_BIN" "$@"
"#
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn probe(value: &str) -> ProbeResult {
        ProbeResult {
            value: value.to_owned(),
            interpreter: None,
        }
    }

    #[test]
    fn every_recipe_is_findable_and_unknown_tools_list_the_supported_ones() {
        for r in RECIPES {
            assert_eq!(recipe_for(r.tool).unwrap().tool, r.tool);
        }
        let err = recipe_for("yarn").unwrap_err().to_string();
        assert!(err.contains("pnpm, bun, npm, uv"), "{err}");
    }

    #[test]
    fn key_changes_with_the_lockfile_and_the_probe_and_keeps_its_shape() {
        let dir = tempfile::tempdir().unwrap();
        let pnpm = recipe_for("pnpm").unwrap();
        assert!(
            cache_key(pnpm, dir.path(), probe("node-abi-127"))
                .unwrap()
                .is_none()
        );

        fs::write(
            dir.path().join("pnpm-lock.yaml"),
            "lockfileVersion: '9.0'\n",
        )
        .unwrap();
        let a = cache_key(pnpm, dir.path(), probe("node-abi-127"))
            .unwrap()
            .unwrap()
            .name;
        let b = cache_key(pnpm, dir.path(), probe("node-abi-137"))
            .unwrap()
            .unwrap()
            .name;
        fs::write(
            dir.path().join("pnpm-lock.yaml"),
            "lockfileVersion: '9.1'\n",
        )
        .unwrap();
        let c = cache_key(pnpm, dir.path(), probe("node-abi-127"))
            .unwrap()
            .unwrap()
            .name;

        assert_ne!(a, b, "a different Node ABI must not share a tree");
        assert_ne!(a, c, "a different lockfile must not share a tree");
        let prefix = format!("pnpm-{}-{}-", std::env::consts::OS, std::env::consts::ARCH);
        assert!(
            a.starts_with(&prefix) && a.len() == prefix.len() + 16,
            "{a}"
        );
    }

    #[test]
    fn bun_prefers_the_text_lockfile() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("bun.lockb"), b"binary").unwrap();
        fs::write(dir.path().join("bun.lock"), "text").unwrap();
        let key = cache_key(recipe_for("bun").unwrap(), dir.path(), probe("no-node"))
            .unwrap()
            .unwrap();
        assert!(key.key_file.ends_with("bun.lock"));
    }

    #[test]
    fn relocatable_venvs_are_recognised_from_pyvenv_cfg() {
        let dir = tempfile::tempdir().unwrap();
        assert!(!venv_is_relocatable(dir.path()));
        fs::write(
            dir.path().join("pyvenv.cfg"),
            "home = /x\nrelocatable = false\n",
        )
        .unwrap();
        assert!(!venv_is_relocatable(dir.path()));
        fs::write(
            dir.path().join("pyvenv.cfg"),
            "home = /x\nrelocatable = true\n",
        )
        .unwrap();
        assert!(venv_is_relocatable(dir.path()));
    }

    #[test]
    fn shims_intercept_only_bare_installs() {
        let script = shim_script(recipe_for("uv").unwrap(), "/bin/cloudcache");
        assert!(script.contains("    sync)"));
        assert!(script.contains("--frozen|--locked) ;;"));
        assert!(script.contains("sync --tool uv --"));
        let npm = shim_script(recipe_for("npm").unwrap(), "/bin/cloudcache");
        assert!(npm.contains("    ci|install|i)"));
    }
}
