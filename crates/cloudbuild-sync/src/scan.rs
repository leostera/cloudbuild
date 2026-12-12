use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use cloudbuild_protocol::{
    ContentHash, Manifest, ManifestEntry, ManifestEntryKind, RelPath, WorkspaceId,
};
use ignore::WalkBuilder;

#[derive(Debug, Clone)]
pub struct ScannedWorkspace {
    pub workspace_id: WorkspaceId,
    pub root: PathBuf,
    pub manifest: Manifest,
    pub hash_to_path: BTreeMap<ContentHash, PathBuf>,
}

/// Walk up from `cwd` to locate the outermost workspace root.
///
/// Recognizes Cargo workspaces (`Cargo.toml` with `[workspace]`), JS/TS workspaces
/// (`package.json` with `"workspaces"` or `bun.lock`/`pnpm-workspace.yaml`), and
/// falls back to the nearest `Cargo.toml`, `package.json`, or `cwd`.
pub fn find_workspace_root(cwd: &Path) -> PathBuf {
    let start = fs::canonicalize(cwd).unwrap_or_else(|_| cwd.to_path_buf());
    let mut candidate: Option<PathBuf> = None;
    let mut cur = start.as_path();
    loop {
        let cargo_toml = cur.join("Cargo.toml");
        if cargo_toml.is_file() {
            if let Ok(text) = fs::read_to_string(&cargo_toml)
                && text.contains("[workspace]")
            {
                return cur.to_path_buf();
            }
            if candidate.is_none() {
                candidate = Some(cur.to_path_buf());
            }
        }
        let pkg_json = cur.join("package.json");
        if pkg_json.is_file() {
            if let Ok(text) = fs::read_to_string(&pkg_json)
                && text.contains("\"workspaces\"")
            {
                return cur.to_path_buf();
            }
            if cur.join("pnpm-workspace.yaml").is_file() {
                return cur.to_path_buf();
            }
            if candidate.is_none() {
                candidate = Some(cur.to_path_buf());
            }
        }
        match cur.parent() {
            Some(parent) => cur = parent,
            None => break,
        }
    }
    candidate.unwrap_or(start)
}

/// Derive a deterministic, valid `WorkspaceId` from a workspace root path.
pub fn derive_workspace_id(root: &Path) -> WorkspaceId {
    let canonical = fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
    let hash = blake3::hash(canonical.to_string_lossy().as_bytes());
    let hex = hash.to_hex();
    let short_hash = &hex[..10];

    let raw_name = canonical
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("workspace");
    let mut slug: String = raw_name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    slug = slug.trim_matches('-').to_owned();
    if slug.is_empty() || !slug.as_bytes()[0].is_ascii_alphanumeric() {
        slug = "ws".to_owned();
    }
    if slug.len() > 48 {
        slug.truncate(48);
    }
    let id = format!("{slug}-{short_hash}");
    WorkspaceId::parse(&id).expect("derived workspace id is always valid")
}

/// Compute BLAKE3-256 hash and byte length of a file by streaming in 64 KiB chunks.
pub fn hash_file(path: &Path) -> io::Result<(ContentHash, u64)> {
    let mut file = File::open(path)?;
    let mut hasher = blake3::Hasher::new();
    let mut buf = [0u8; 64 * 1024];
    let mut total = 0u64;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total += n as u64;
    }
    Ok((
        ContentHash::from_bytes(*hasher.finalize().as_bytes()),
        total,
    ))
}

#[cfg(unix)]
fn file_mode(meta: &fs::Metadata) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    if meta.permissions().mode() & 0o111 != 0 {
        0o755
    } else {
        0o644
    }
}

#[cfg(not(unix))]
fn file_mode(_meta: &fs::Metadata) -> u32 {
    0o644
}

/// Scan a local Cargo workspace respecting `.gitignore`, excluding `.git/` and root `target/`.
pub fn scan_workspace(root: &Path) -> Result<ScannedWorkspace> {
    let root = fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
    let workspace_id = derive_workspace_id(&root);
    let mut entries = Vec::new();
    let mut hash_to_path = BTreeMap::new();

    let walker = WalkBuilder::new(&root)
        .hidden(false)
        .git_ignore(true)
        .git_global(true)
        .git_exclude(true)
        .follow_links(false)
        .filter_entry({
            let root = root.clone();
            move |entry| {
                if entry.path() == root {
                    return true;
                }
                let Ok(rel) = entry.path().strip_prefix(&root) else {
                    return false;
                };
                if let Some(first) = rel.components().next() {
                    let s = first.as_os_str();
                    if s == ".git" || s == "target" || s == "node_modules" {
                        return false;
                    }
                }
                !entry
                    .file_name()
                    .to_str()
                    .is_some_and(|n| n == "node_modules" || n == ".wrangler")
            }
        })
        .build();

    for item in walker {
        let entry = item.context("walking workspace")?;
        let path = entry.path();
        if path == root {
            continue;
        }
        let meta = fs::symlink_metadata(path)
            .with_context(|| format!("reading metadata for {}", path.display()))?;
        if meta.is_dir() {
            continue;
        }

        let rel_os = path.strip_prefix(&root)?;
        let rel = RelPath::from_os_relative(rel_os)
            .with_context(|| format!("normalizing relative path {}", rel_os.display()))?;

        if meta.file_type().is_symlink() {
            let target = fs::read_link(path)
                .with_context(|| format!("reading symlink {}", path.display()))?;
            entries.push(ManifestEntry {
                path: rel,
                kind: ManifestEntryKind::Symlink {
                    target: target.to_string_lossy().into_owned(),
                },
            });
        } else if meta.is_file() {
            let (hash, len) =
                hash_file(path).with_context(|| format!("hashing {}", path.display()))?;
            let mode = file_mode(&meta);
            hash_to_path
                .entry(hash)
                .or_insert_with(|| path.to_path_buf());
            entries.push(ManifestEntry {
                path: rel,
                kind: ManifestEntryKind::File { hash, len, mode },
            });
        }
    }

    entries.sort_by(|a, b| a.path.cmp(&b.path));

    Ok(ScannedWorkspace {
        workspace_id,
        root,
        manifest: Manifest { entries },
        hash_to_path,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scans_files_and_skips_git_and_target() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join(".git")).unwrap();
        fs::write(dir.path().join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
        fs::create_dir_all(dir.path().join("target/debug")).unwrap();
        fs::write(dir.path().join("target/debug/bin"), "binary").unwrap();
        fs::create_dir_all(dir.path().join("src")).unwrap();
        fs::write(
            dir.path().join("Cargo.toml"),
            "[package]\nname = \"demo\"\n",
        )
        .unwrap();
        fs::write(dir.path().join("src/main.rs"), "fn main() {}\n").unwrap();

        let scanned = scan_workspace(dir.path()).unwrap();
        let paths: Vec<&str> = scanned
            .manifest
            .entries
            .iter()
            .map(|e| e.path.as_str())
            .collect();
        assert_eq!(paths, vec!["Cargo.toml", "src/main.rs"]);
    }
}
