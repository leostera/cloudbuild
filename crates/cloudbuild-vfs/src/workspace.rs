//! Workspace members' dependency directories (RFD0005).
//!
//! In a pnpm, npm or bun workspace, an install writes `node_modules` directories inside workspace
//! members as well as at the root: pnpm and bun link each member's direct dependencies there, and
//! npm nests versions that conflict with the hoisted ones. A tree that only holds the root
//! `node_modules` leaves members unable to resolve their own dependencies.
//!
//! On a miss, the member directories the install created are grafted into the same tree under
//! [`WORKSPACE_DIR`], at their path relative to the project. On a hit, they are copied out of the
//! mount into place: they are small (mostly relative symlinks into the root store), and a copy
//! keeps those relative links resolving from the member's own location.

use std::collections::BTreeSet;
use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use walkdir::WalkDir;

use crate::manifest::Graft;

/// Where member `node_modules` directories live inside the root tree.
pub const WORKSPACE_DIR: &str = ".cloudcache-workspace";
const NODE_MODULES: &str = "node_modules";
/// pnpm records the absolute path of every workspace project here, with the time it last checked
/// them; a checkout at another path, or with newer manifests, makes pnpm reinstall before `run`.
const PNPM_WORKSPACE_STATE: &str = ".pnpm-workspace-state-v1.json";

/// Workspace members a lockfile installs into, relative to the project; the root is not included.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Members {
    Known(BTreeSet<PathBuf>),
    /// A lockfile format CloudCache cannot read (`bun.lockb`).
    Unknown,
}

/// Reads the workspace members from a lockfile: pnpm's `importers`, npm's `packages` entries
/// outside `node_modules`, and bun's `workspaces`.
pub fn members(lockfile: &Path) -> Result<Members> {
    let name = lockfile
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default();
    if name == "bun.lockb" {
        return Ok(Members::Unknown);
    }
    let text =
        fs::read_to_string(lockfile).with_context(|| format!("read {}", lockfile.display()))?;
    let paths: Vec<String> = match name {
        "pnpm-lock.yaml" => pnpm_importers(&text),
        "package-lock.json" => {
            let lock: serde_json::Value =
                serde_json::from_str(&text).context("parse package-lock.json")?;
            let packages = lock.get("packages").and_then(|p| p.as_object());
            packages
                .map(|p| {
                    p.keys()
                        .filter(|k| !k.split('/').any(|c| c == NODE_MODULES))
                        .cloned()
                        .collect()
                })
                .unwrap_or_default()
        }
        "bun.lock" => {
            let lock: serde_json::Value =
                serde_json::from_str(&strip_jsonc(&text)).context("parse bun.lock")?;
            let workspaces = lock.get("workspaces").and_then(|w| w.as_object());
            workspaces
                .map(|w| w.keys().cloned().collect())
                .unwrap_or_default()
        }
        other => bail!("no workspace support for {other}"),
    };
    let mut members = BTreeSet::new();
    for p in paths {
        let path = PathBuf::from(&p);
        if p.is_empty() || p == "." {
            continue;
        }
        if path.is_absolute()
            || path
                .components()
                .any(|c| !matches!(c, std::path::Component::Normal(_)))
        {
            // Links to directories outside the project are not part of its install.
            continue;
        }
        members.insert(path);
    }
    Ok(Members::Known(members))
}

/// The keys of the top-level `importers:` mapping in a pnpm lockfile.
fn pnpm_importers(text: &str) -> Vec<String> {
    let mut keys = Vec::new();
    let mut in_importers = false;
    for line in text.lines() {
        if !line.starts_with(' ') && !line.is_empty() {
            in_importers = line.trim_end() == "importers:";
            continue;
        }
        let Some(rest) = line
            .strip_prefix("  ")
            .filter(|r| in_importers && !r.starts_with(' '))
        else {
            continue;
        };
        let key = rest.trim_end().trim_end_matches(" {}");
        if let Some(key) = key.strip_suffix(':') {
            keys.push(key.trim_matches(|c| c == '\'' || c == '"').to_owned());
        }
    }
    keys
}

/// Turns bun's JSONC lockfile into JSON: drops `//` comments and trailing commas.
fn strip_jsonc(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    let mut in_string = false;
    while let Some(c) = chars.next() {
        if in_string {
            out.push(c);
            match c {
                '\\' => out.extend(chars.next()),
                '"' => in_string = false,
                _ => {}
            }
            continue;
        }
        match c {
            '"' => {
                in_string = true;
                out.push(c);
            }
            '/' if chars.peek() == Some(&'/') => {
                for next in chars.by_ref() {
                    if next == '\n' {
                        out.push('\n');
                        break;
                    }
                }
            }
            ',' => {
                let rest: String = chars.clone().take_while(|n| n.is_whitespace()).collect();
                let after = chars.clone().nth(rest.chars().count());
                if !matches!(after, Some('}') | Some(']')) {
                    out.push(c);
                }
            }
            _ => out.push(c),
        }
    }
    out
}

/// Whether any directory below the project (outside the root `node_modules`) holds a
/// `node_modules`. Walks sources only: never descends into `node_modules`, `.git`, or symlinks.
pub fn has_member_modules(project_dir: &Path) -> Result<bool> {
    let mut walk = WalkDir::new(project_dir)
        .follow_links(false)
        .min_depth(1)
        .into_iter();
    while let Some(entry) = walk.next() {
        let entry = match entry {
            Ok(entry) => entry,
            Err(e) if e.io_error().map(|io| io.kind()) == Some(ErrorKind::PermissionDenied) => {
                continue;
            }
            Err(e) => return Err(e.into()),
        };
        if !entry.file_type().is_dir() {
            continue;
        }
        if entry.file_name() == NODE_MODULES {
            if entry.depth() > 1 {
                return Ok(true);
            }
            walk.skip_current_dir();
        } else if entry.file_name() == ".git" {
            walk.skip_current_dir();
        }
    }
    Ok(false)
}

/// Grafts for the members whose `node_modules` the install created.
pub fn grafts(project_dir: &Path, members: &BTreeSet<PathBuf>) -> Vec<Graft> {
    members
        .iter()
        .filter(|m| {
            fs::symlink_metadata(project_dir.join(m).join(NODE_MODULES)).is_ok_and(|md| md.is_dir())
        })
        .map(|member| Graft {
            at: Path::new(WORKSPACE_DIR).join(member).join(NODE_MODULES),
            source: project_dir.join(member).join(NODE_MODULES),
        })
        .collect()
}

/// After a hit was mounted at `root_modules`: copies each member's `node_modules` from the mount
/// into the checkout, replacing what is there, and points pnpm's workspace state at this
/// checkout. Returns the members restored.
pub fn restore(root_modules: &Path, project_dir: &Path) -> Result<Vec<PathBuf>> {
    let stored = root_modules.join(WORKSPACE_DIR);
    let mut restored = Vec::new();
    if stored.is_dir() {
        let mut walk = WalkDir::new(&stored)
            .follow_links(false)
            .min_depth(1)
            .into_iter();
        while let Some(entry) = walk.next() {
            let entry = entry?;
            if !(entry.file_type().is_dir() && entry.file_name() == NODE_MODULES) {
                continue;
            }
            walk.skip_current_dir();
            let member = entry
                .path()
                .parent()
                .context("member path")?
                .strip_prefix(&stored)?
                .to_path_buf();
            let member_dir = project_dir.join(&member);
            if !member_dir.is_dir() {
                bail!(
                    "workspace member {} is missing from this checkout",
                    member.display()
                );
            }
            replace_with_copy(entry.path(), &member_dir.join(NODE_MODULES))?;
            restored.push(member);
        }
    }
    retarget_pnpm_state(root_modules, project_dir)?;
    Ok(restored)
}

/// Copies `src` to a temporary sibling of `dst`, then swaps it in.
fn replace_with_copy(src: &Path, dst: &Path) -> Result<()> {
    let stage = tempfile::Builder::new()
        .prefix(".cloudcache-member-")
        .tempdir_in(dst.parent().context("member output has no parent")?)?;
    let tmp = stage.path().join(NODE_MODULES);
    copy_tree(src, &tmp).with_context(|| format!("copy {} to {}", src.display(), tmp.display()))?;
    match fs::symlink_metadata(dst) {
        Ok(meta) if meta.is_dir() => fs::remove_dir_all(dst)?,
        Ok(_) => fs::remove_file(dst)?,
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    fs::rename(&tmp, dst).with_context(|| format!("move {} into place", dst.display()))?;
    Ok(())
}

/// Recreates `src` at `dst`: directories, regular files with their permissions, and symlinks
/// with their targets unchanged.
fn copy_tree(src: &Path, dst: &Path) -> Result<()> {
    // Bound both queued paths and concurrent reads. A symlink-only pnpm member never
    // spawns a thread; large npm members can overlap NFS reads and pack downloads.
    const BATCH: usize = 256;
    let mut files = Vec::new();
    for entry in WalkDir::new(src).follow_links(false) {
        let entry = entry?;
        let to = dst.join(entry.path().strip_prefix(src)?);
        let file_type = entry.file_type();
        if file_type.is_dir() {
            fs::create_dir(&to)?;
            let mode = entry.metadata()?.permissions().mode() & 0o7777;
            fs::set_permissions(&to, fs::Permissions::from_mode(mode | 0o700))?;
        } else if file_type.is_symlink() {
            symlink(fs::read_link(entry.path())?, &to)?;
        } else if file_type.is_file() {
            files.push(FileCopy {
                from: entry.into_path(),
                to,
            });
            if files.len() == BATCH {
                copy_files(&files)?;
                files.clear();
            }
        }
    }
    copy_files(&files)
}

/// A file to copy into the stage.
struct FileCopy {
    from: PathBuf,
    to: PathBuf,
}

fn copy_files(files: &[FileCopy]) -> Result<()> {
    const WORKERS: usize = 8;
    fn copy(chunk: &[FileCopy]) -> Result<()> {
        for FileCopy { from, to } in chunk {
            // Reserve the name in our private stage. Even on a case-folding volume, a
            // file cannot overwrite a symlink or a file created by another worker.
            fs::File::create_new(to)?;
            fs::copy(from, to).with_context(|| format!("copy {}", from.display()))?;
        }
        Ok(())
    }
    if files.len() < WORKERS * 2 {
        return copy(files);
    }
    std::thread::scope(|scope| {
        let workers: Vec<_> = files
            .chunks(files.len().div_ceil(WORKERS))
            .map(|chunk| std::thread::Builder::new().spawn_scoped(scope, move || copy(chunk)))
            .collect::<std::io::Result<_>>()?;
        for worker in workers {
            worker
                .join()
                .map_err(|_| anyhow::anyhow!("workspace copy worker panicked"))??;
        }
        Ok(())
    })
}

/// Rewrites pnpm's workspace state so its project paths are under `project_dir`, validated now.
/// The original root is the shortest recorded project path, of which every other is a subpath.
fn retarget_pnpm_state(root_modules: &Path, project_dir: &Path) -> Result<()> {
    let path = root_modules.join(PNPM_WORKSPACE_STATE);
    let raw = match fs::read(&path) {
        Ok(raw) => raw,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    let mut state: serde_json::Value =
        serde_json::from_slice(&raw).context("parse pnpm workspace state")?;
    let Some(projects) = state.get("projects").and_then(|p| p.as_object()) else {
        return Ok(());
    };
    let Some(old_root) = projects.keys().min_by_key(|k| k.len()).cloned() else {
        return Ok(());
    };
    let under = |k: &str| k == old_root || k.starts_with(&format!("{old_root}/"));
    if !projects.keys().all(|k| under(k)) {
        return Ok(());
    }
    let new_root = fs::canonicalize(project_dir)?
        .to_string_lossy()
        .into_owned();
    let retargeted: serde_json::Map<String, serde_json::Value> = projects
        .iter()
        .map(|(k, v)| (format!("{new_root}{}", &k[old_root.len()..]), v.clone()))
        .collect();
    state["projects"] = serde_json::Value::Object(retargeted);
    let now_ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as u64;
    state["lastValidatedTimestamp"] = serde_json::Value::from(now_ms);
    fs::write(&path, serde_json::to_vec_pretty(&state)?)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tree(root: &Path, dirs: &[&str]) {
        for d in dirs {
            fs::create_dir_all(root.join(d)).unwrap();
        }
    }

    const PNPM_LOCK: &str = "lockfileVersion: '9.0'\n\nimporters:\n\n  .:\n    devDependencies:\n      is-number:\n        specifier: 7.0.0\n        version: 7.0.0\n\n  packages/app:\n    dependencies:\n      is-odd:\n        specifier: 3.0.1\n        version: 3.0.1\n\n  'packages/my lib': {}\n\npackages:\n\n  is-number@7.0.0:\n    resolution: {integrity: sha512-x}\n";
    const NPM_LOCK: &str = r#"{"lockfileVersion":3,"packages":{"":{"workspaces":["packages/*"]},"node_modules/app":{"link":true},"node_modules/is-odd":{},"packages/app":{"name":"app"},"packages/app/node_modules/is-number":{},"packages/lib":{}}}"#;
    const BUN_LOCK: &str = "{\n  \"lockfileVersion\": 2,\n  // a comment\n  \"workspaces\": {\n    \"\": { \"name\": \"root\", },\n    \"packages/app\": { \"name\": \"app\", \"dependencies\": { \"a,b\": \"1\", }, },\n  },\n  \"packages\": { \"is-odd\": [\"is-odd@3.0.1\", \"\", {}, \"sha512-x//y\"], },\n}\n";

    fn members_of(name: &str, text: &str) -> Members {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join(name);
        fs::write(&path, text).unwrap();
        members(&path).unwrap()
    }

    fn known(paths: &[&str]) -> Members {
        Members::Known(paths.iter().map(PathBuf::from).collect())
    }

    #[test]
    fn reads_members_from_each_lockfile() {
        assert_eq!(
            members_of("pnpm-lock.yaml", PNPM_LOCK),
            known(&["packages/app", "packages/my lib"])
        );
        assert_eq!(
            members_of("package-lock.json", NPM_LOCK),
            known(&["packages/app", "packages/lib"])
        );
        assert_eq!(members_of("bun.lock", BUN_LOCK), known(&["packages/app"]));
        assert_eq!(members_of("bun.lockb", "binary"), Members::Unknown);
        assert_eq!(
            members_of("pnpm-lock.yaml", "lockfileVersion: '9.0'\n"),
            known(&[])
        );
    }

    #[test]
    fn ignores_members_outside_the_project() {
        let lock = "importers:\n\n  .: {}\n\n  ../shared:\n    dependencies: {}\n";
        assert_eq!(members_of("pnpm-lock.yaml", lock), known(&[]));
    }

    #[test]
    fn grafts_members_that_have_node_modules() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        tree(root, &["packages/app/node_modules", "packages/lib"]);
        let members: BTreeSet<PathBuf> = ["packages/app", "packages/lib"]
            .iter()
            .map(PathBuf::from)
            .collect();
        let g = grafts(root, &members);
        assert_eq!(g.len(), 1);
        assert_eq!(
            g[0].at,
            PathBuf::from(".cloudcache-workspace/packages/app/node_modules")
        );
        assert_eq!(g[0].source, root.join("packages/app/node_modules"));
    }

    #[test]
    fn finds_member_modules_without_entering_node_modules_or_git() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        tree(
            root,
            &[
                "node_modules/.pnpm/a/node_modules/b",
                ".git/x/node_modules",
                "src",
            ],
        );
        assert!(!has_member_modules(root).unwrap());
        tree(root, &["tools/deep/node_modules"]);
        assert!(has_member_modules(root).unwrap());
    }

    #[test]
    fn restores_members_with_relative_links_and_retargets_pnpm_state() {
        let tmp = tempfile::tempdir().unwrap();
        let project = tmp.path().join("checkout-b");
        let modules = project.join("node_modules");
        let stored = modules
            .join(WORKSPACE_DIR)
            .join("packages/app/node_modules");
        tree(
            &project,
            &[
                "packages/app",
                "node_modules/.pnpm/is-odd/node_modules/is-odd",
            ],
        );
        fs::create_dir_all(stored.join(".bin")).unwrap();
        symlink(
            "../../../node_modules/.pnpm/is-odd/node_modules/is-odd",
            stored.join("is-odd"),
        )
        .unwrap();
        fs::write(stored.join(".bin/odd"), "#!/bin/sh\n").unwrap();
        fs::set_permissions(stored.join(".bin/odd"), fs::Permissions::from_mode(0o755)).unwrap();
        // A stale directory from an earlier install is replaced.
        fs::create_dir_all(project.join("packages/app/node_modules/stale")).unwrap();
        fs::write(
            modules.join(PNPM_WORKSPACE_STATE),
            r#"{"lastValidatedTimestamp":1,"projects":{"/old/a":{"name":"root"},"/old/a/packages/app":{"name":"app"}}}"#,
        )
        .unwrap();

        let restored = restore(&modules, &project).unwrap();
        assert_eq!(restored, vec![PathBuf::from("packages/app")]);
        let member_modules = project.join("packages/app/node_modules");
        assert!(
            member_modules.join("is-odd").is_dir(),
            "relative link resolves from the member"
        );
        assert!(!member_modules.join("stale").exists());
        let mode = fs::metadata(member_modules.join(".bin/odd"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o111, 0o111);

        let state: serde_json::Value =
            serde_json::from_slice(&fs::read(modules.join(PNPM_WORKSPACE_STATE)).unwrap()).unwrap();
        let root = fs::canonicalize(&project)
            .unwrap()
            .to_string_lossy()
            .into_owned();
        let keys: BTreeSet<String> = state["projects"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        assert_eq!(keys, [root.clone(), format!("{root}/packages/app")].into());
        assert!(state["lastValidatedTimestamp"].as_u64().unwrap() > 1);
    }

    #[test]
    fn copies_multiple_batches_before_replacing_a_member() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("source");
        let dst = tmp.path().join(NODE_MODULES);
        fs::create_dir(&src)?;
        fs::create_dir(&dst)?;
        fs::write(dst.join("stale"), "old")?;
        for i in 0i32..301 {
            fs::write(src.join(i.to_string()), i.to_le_bytes())?;
        }
        symlink("299", src.join("alias"))?;
        replace_with_copy(&src, &dst)?;
        assert!(!dst.join("stale").exists());
        for i in 0i32..301 {
            assert_eq!(fs::read(dst.join(i.to_string()))?, i.to_le_bytes());
        }
        assert_eq!(fs::read_link(dst.join("alias"))?, Path::new("299"));
        assert_eq!(fs::read_dir(tmp.path())?.count(), 2);
        // A failed copy cannot publish an incomplete tree or leave its stage behind.
        assert!(replace_with_copy(&src.join("not-present"), &dst).is_err());
        assert_eq!(fs::read(dst.join("alias"))?, 299i32.to_le_bytes());
        assert_eq!(fs::read_dir(tmp.path())?.count(), 2);
        Ok(())
    }

    #[test]
    fn refuses_a_hit_whose_member_is_not_in_the_checkout() {
        let tmp = tempfile::tempdir().unwrap();
        let project = tmp.path();
        fs::create_dir_all(
            project
                .join("node_modules")
                .join(WORKSPACE_DIR)
                .join("gone/node_modules"),
        )
        .unwrap();
        assert!(restore(&project.join("node_modules"), project).is_err());
    }
}
