use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use anyhow::{Context, Result, bail};
use cloudbuild_protocol::{Manifest, ManifestEntryKind, RelPath};

use crate::cas::CasStore;
use crate::scan::hash_file;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ApplyStats {
    pub written: usize,
    pub deleted: usize,
    pub unchanged: usize,
}

/// Materialize `manifest` into `src_root` using blobs from `cas`.
///
/// - Writes new or changed files from CAS.
/// - Removes files that no longer exist in `manifest`, never touching `target/`, `.git/`,
///   or any caller-supplied `preserve_dirs` (e.g. `node_modules`, `.vite`).
/// - Rejects symlinks that attempt to escape `src_root`.
pub fn apply_manifest(
    src_root: &Path,
    cas: &CasStore,
    manifest: &Manifest,
    preserve_dirs: &[RelPath],
) -> Result<ApplyStats> {
    fs::create_dir_all(src_root)?;
    let mut stats = ApplyStats::default();

    let mut desired = BTreeMap::new();
    for entry in &manifest.entries {
        if desired.insert(entry.path.clone(), &entry.kind).is_some() {
            bail!("duplicate manifest path {}", entry.path);
        }
    }

    // 0. Pre-validate the entire manifest BEFORE deleting or mutating any files on disk:
    //    - reject entries targeting built-in or caller-supplied preserved directories
    //    - reject path prefix conflicts (e.g. `a` and `a/b` in the same manifest, which would
    //      allow symlink write-through into preserved directories or corrupt file/dir transitions)
    //    - validate every symlink target and verify every referenced CAS blob exists upfront
    let mut prev_path: Option<&str> = None;
    for (rel, kind) in &desired {
        let rel_str = rel.as_str();
        if is_protected_manifest_path(rel_str, preserve_dirs) {
            bail!("manifest path {rel_str:?} targets a preserved directory");
        }
        if let Some(prev) = prev_path
            && rel_str.starts_with(prev)
            && rel_str.as_bytes().get(prev.len()) == Some(&b'/')
        {
            bail!("manifest path conflict between {prev:?} and {rel_str:?}");
        }
        prev_path = Some(rel_str);

        match kind {
            ManifestEntryKind::File { hash, .. } => {
                if !cas.contains(*hash) {
                    return Err(crate::cas::CasError::MissingBlob(*hash).into());
                }
            }
            ManifestEntryKind::Symlink { target } => {
                validate_symlink_target(rel, target)?;
            }
        }
    }

    // 1. Delete files present on disk that are not in the desired manifest.
    let existing = collect_existing_paths(src_root, preserve_dirs)?;
    for rel in &existing {
        if !desired.contains_key(rel) {
            let full = rel.join_under(src_root);
            if full.symlink_metadata().is_ok() {
                remove_file_forcing_writable(&full)
                    .with_context(|| format!("removing stale file {}", full.display()))?;
                stats.deleted += 1;
                prune_empty_parents(&full, src_root);
            }
        }
    }

    // 2. Materialize desired entries.
    for (rel, kind) in desired {
        let dest = rel.join_under(src_root);
        match kind {
            ManifestEntryKind::File { hash, len, mode } => {
                if let Ok(meta) = fs::symlink_metadata(&dest) {
                    if meta.is_file() && meta.len() == *len {
                        if let Ok((existing_hash, _)) = hash_file(&dest)
                            && existing_hash == *hash
                        {
                            set_mode(&dest, *mode)?;
                            stats.unchanged += 1;
                            continue;
                        }
                    } else if meta.file_type().is_symlink() {
                        remove_file_forcing_writable(&dest)?;
                    } else if meta.is_dir() {
                        remove_dir_all_forcing_writable(&dest)?;
                    }
                    // Ensure an existing read-only file can be overwritten cleanly.
                    make_path_writable(&dest);
                }
                cas.copy_to(*hash, &dest)
                    .with_context(|| format!("materializing {}", rel))?;
                set_mode(&dest, *mode)?;
                stats.written += 1;
            }
            ManifestEntryKind::Symlink { target } => {
                validate_symlink_target(&rel, target)?;
                if let Ok(meta) = fs::symlink_metadata(&dest) {
                    if meta.file_type().is_symlink()
                        && fs::read_link(&dest)
                            .map(|t| t.to_string_lossy() == target.as_str())
                            .unwrap_or(false)
                    {
                        stats.unchanged += 1;
                        continue;
                    }
                    if meta.is_dir() {
                        remove_dir_all_forcing_writable(&dest)?;
                    } else {
                        remove_file_forcing_writable(&dest)?;
                    }
                }
                if let Some(parent) = dest.parent() {
                    fs::create_dir_all(parent)?;
                }
                create_symlink(target, &dest)?;
                stats.written += 1;
            }
        }
    }

    Ok(stats)
}

#[cfg(unix)]
fn make_path_writable(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    if let Ok(meta) = fs::symlink_metadata(path) {
        if meta.file_type().is_symlink() {
            return;
        }
        let mode = meta.permissions().mode();
        let wanted = if meta.is_dir() {
            mode | 0o700
        } else {
            mode | 0o600
        };
        if wanted != mode {
            let _ = fs::set_permissions(path, fs::Permissions::from_mode(wanted));
        }
    }
}

#[cfg(not(unix))]
fn make_path_writable(path: &Path) {
    if let Ok(meta) = fs::symlink_metadata(path) {
        let mut perms = meta.permissions();
        if perms.readonly() {
            #[allow(clippy::permissions_set_readonly_false)]
            perms.set_readonly(false);
            let _ = fs::set_permissions(path, perms);
        }
    }
}

fn remove_file_forcing_writable(path: &Path) -> std::io::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
            if let Some(parent) = path.parent() {
                make_path_writable(parent);
            }
            make_path_writable(path);
            fs::remove_file(path)
        }
        Err(err) => Err(err),
    }
}

fn make_tree_writable(dir: &Path) {
    make_path_writable(dir);
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if let Ok(meta) = fs::symlink_metadata(&p) {
                if meta.is_dir() {
                    make_tree_writable(&p);
                } else {
                    make_path_writable(&p);
                }
            }
        }
    }
}

fn remove_dir_all_forcing_writable(dir: &Path) -> std::io::Result<()> {
    match fs::remove_dir_all(dir) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
            if let Some(parent) = dir.parent() {
                make_path_writable(parent);
            }
            make_tree_writable(dir);
            fs::remove_dir_all(dir)
        }
        Err(err) => Err(err),
    }
}

fn validate_symlink_target(link_path: &RelPath, target: &str) -> Result<()> {
    if target.starts_with('/') || target.contains('\0') {
        bail!("symlink {link_path} has disallowed absolute target {target:?}");
    }
    // Simulate resolution relative to the link's parent directory inside workspace root.
    let mut depth: isize = link_path.as_str().split('/').count().saturating_sub(1) as isize;
    for seg in target.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                depth -= 1;
                if depth < 0 {
                    bail!("symlink {link_path} -> {target:?} escapes workspace root");
                }
            }
            _ => depth += 1,
        }
    }
    Ok(())
}

fn collect_existing_paths(src_root: &Path, preserve_dirs: &[RelPath]) -> Result<BTreeSet<RelPath>> {
    let mut out = BTreeSet::new();
    collect_rec(src_root, src_root, preserve_dirs, &mut out)?;
    Ok(out)
}

fn is_preserved(rel_str: &str, preserve_dirs: &[RelPath]) -> bool {
    preserve_dirs.iter().any(|p| {
        let prefix = p.as_str();
        rel_str == prefix || rel_str.starts_with(&format!("{prefix}/"))
    })
}

fn is_protected_manifest_path(rel_str: &str, preserve_dirs: &[RelPath]) -> bool {
    if is_preserved(rel_str, preserve_dirs) {
        return true;
    }
    let mut segs = rel_str.split('/');
    if matches!(segs.next(), Some("target" | ".git" | "node_modules")) {
        return true;
    }
    rel_str.split('/').any(|s| s == "node_modules")
}

fn collect_rec(
    root: &Path,
    dir: &Path,
    preserve_dirs: &[RelPath],
    out: &mut BTreeSet<RelPath>,
) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let rel_os = path.strip_prefix(root)?;
        if let Some(first) = rel_os.components().next() {
            let s = first.as_os_str();
            if s == "target" || s == ".git" || s == "node_modules" {
                continue;
            }
        }
        if path.file_name().is_some_and(|n| n == "node_modules") {
            continue;
        }
        let rel_parsed = RelPath::from_os_relative(rel_os).ok();
        if let Some(rel) = &rel_parsed
            && is_preserved(rel.as_str(), preserve_dirs)
        {
            continue;
        }
        let meta = fs::symlink_metadata(&path)?;
        if meta.is_dir() {
            collect_rec(root, &path, preserve_dirs, out)?;
        } else if let Some(rel) = rel_parsed {
            out.insert(rel);
        }
    }
    Ok(())
}

fn prune_empty_parents(file: &Path, root: &Path) {
    let mut cur = file.parent();
    while let Some(dir) = cur {
        if dir == root {
            break;
        }
        if fs::remove_dir(dir).is_err() {
            break;
        }
        cur = dir.parent();
    }
}

#[cfg(unix)]
fn set_mode(path: &Path, mode: u32) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let perm = fs::Permissions::from_mode(if mode & 0o111 != 0 { 0o755 } else { 0o644 });
    fs::set_permissions(path, perm)?;
    Ok(())
}

#[cfg(not(unix))]
fn set_mode(_path: &Path, _mode: u32) -> Result<()> {
    Ok(())
}

#[cfg(unix)]
fn create_symlink(target: &str, dest: &Path) -> Result<()> {
    std::os::unix::fs::symlink(target, dest)?;
    Ok(())
}

#[cfg(not(unix))]
fn create_symlink(target: &str, dest: &Path) -> Result<()> {
    std::os::windows::fs::symlink_file(target, dest)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scan::scan_workspace;

    #[test]
    fn applies_adds_updates_and_deletes_without_touching_target() {
        let src_dir = tempfile::tempdir().unwrap();
        let cas_dir = tempfile::tempdir().unwrap();
        let dst_dir = tempfile::tempdir().unwrap();
        let cas = CasStore::open(cas_dir.path()).unwrap();

        fs::create_dir_all(src_dir.path().join("src")).unwrap();
        fs::write(src_dir.path().join("Cargo.toml"), "[package]\nname=\"a\"\n").unwrap();
        fs::write(
            src_dir.path().join("src/lib.rs"),
            "pub fn x() -> i32 { 1 }\n",
        )
        .unwrap();

        // Pre-existing target dir on remote must never be deleted.
        fs::create_dir_all(dst_dir.path().join("target/debug")).unwrap();
        fs::write(dst_dir.path().join("target/debug/keep"), "ok").unwrap();

        let scanned = scan_workspace(src_dir.path()).unwrap();
        for (hash, path) in &scanned.hash_to_path {
            let bytes = fs::read(path).unwrap();
            cas.put_bytes(*hash, &bytes).unwrap();
        }

        let first = apply_manifest(dst_dir.path(), &cas, &scanned.manifest, &[]).unwrap();
        assert_eq!(
            first,
            ApplyStats {
                written: 2,
                deleted: 0,
                unchanged: 0
            }
        );
        assert!(dst_dir.path().join("target/debug/keep").is_file());

        // Second apply with no changes writes nothing.
        let second = apply_manifest(dst_dir.path(), &cas, &scanned.manifest, &[]).unwrap();
        assert_eq!(
            second,
            ApplyStats {
                written: 0,
                deleted: 0,
                unchanged: 2
            }
        );

        // Delete src/lib.rs and re-apply.
        fs::remove_file(src_dir.path().join("src/lib.rs")).unwrap();
        let scanned2 = scan_workspace(src_dir.path()).unwrap();
        let third = apply_manifest(dst_dir.path(), &cas, &scanned2.manifest, &[]).unwrap();
        assert_eq!(
            third,
            ApplyStats {
                written: 0,
                deleted: 1,
                unchanged: 1
            }
        );
        assert!(!dst_dir.path().join("src/lib.rs").exists());
        assert!(dst_dir.path().join("target/debug/keep").is_file());
    }

    #[test]
    fn failed_apply_with_missing_blob_preserves_existing_workspace_files() {
        use cloudbuild_protocol::{ContentHash, ManifestEntry};

        let cas_dir = tempfile::tempdir().unwrap();
        let dst_dir = tempfile::tempdir().unwrap();
        let cas = CasStore::open(cas_dir.path()).unwrap();

        let data_a = b"existing-source-file
";
        let hash_a = ContentHash::from_bytes(*blake3::hash(data_a).as_bytes());
        cas.put_bytes(hash_a, data_a).unwrap();

        let initial = Manifest {
            entries: vec![ManifestEntry {
                path: RelPath::parse("src/main.rs").unwrap(),
                kind: ManifestEntryKind::File {
                    hash: hash_a,
                    len: data_a.len() as u64,
                    mode: 0o644,
                },
            }],
        };
        apply_manifest(dst_dir.path(), &cas, &initial, &[]).unwrap();
        assert_eq!(
            fs::read(dst_dir.path().join("src/main.rs")).unwrap(),
            data_a
        );

        // Apply a new manifest that deletes src/main.rs and adds a file whose blob is MISSING.
        let missing_hash = ContentHash::from_bytes([0xde; 32]);
        let broken = Manifest {
            entries: vec![ManifestEntry {
                path: RelPath::parse("src/new.rs").unwrap(),
                kind: ManifestEntryKind::File {
                    hash: missing_hash,
                    len: 12,
                    mode: 0o644,
                },
            }],
        };
        assert!(apply_manifest(dst_dir.path(), &cas, &broken, &[]).is_err());

        // Existing workspace files MUST remain intact when apply fails!
        assert!(
            dst_dir.path().join("src/main.rs").is_file(),
            "failed apply_manifest wiped existing src/main.rs before checking missing blobs!"
        );
        assert_eq!(
            fs::read(dst_dir.path().join("src/main.rs")).unwrap(),
            data_a
        );
    }

    #[test]
    fn failed_apply_with_escaping_symlink_preserves_existing_workspace_files() {
        use cloudbuild_protocol::{ContentHash, ManifestEntry};

        let cas_dir = tempfile::tempdir().unwrap();
        let dst_dir = tempfile::tempdir().unwrap();
        let cas = CasStore::open(cas_dir.path()).unwrap();

        let data_a = b"keep-me
";
        let hash_a = ContentHash::from_bytes(*blake3::hash(data_a).as_bytes());
        cas.put_bytes(hash_a, data_a).unwrap();

        let initial = Manifest {
            entries: vec![ManifestEntry {
                path: RelPath::parse("Cargo.toml").unwrap(),
                kind: ManifestEntryKind::File {
                    hash: hash_a,
                    len: data_a.len() as u64,
                    mode: 0o644,
                },
            }],
        };
        apply_manifest(dst_dir.path(), &cas, &initial, &[]).unwrap();

        let escaping = Manifest {
            entries: vec![ManifestEntry {
                path: RelPath::parse("evil").unwrap(),
                kind: ManifestEntryKind::Symlink {
                    target: "../../etc/passwd".to_owned(),
                },
            }],
        };
        assert!(apply_manifest(dst_dir.path(), &cas, &escaping, &[]).is_err());
        assert!(
            dst_dir.path().join("Cargo.toml").is_file(),
            "failed apply_manifest wiped Cargo.toml before rejecting escaping symlink!"
        );
    }

    #[test]
    fn symlink_prefix_conflict_cannot_write_into_preserved_target_or_git_dirs() {
        use cloudbuild_protocol::{ContentHash, ManifestEntry};

        let cas_dir = tempfile::tempdir().unwrap();
        let dst_dir = tempfile::tempdir().unwrap();
        let cas = CasStore::open(cas_dir.path()).unwrap();

        fs::create_dir_all(dst_dir.path().join("target/debug")).unwrap();
        fs::write(dst_dir.path().join("target/debug/keep"), "clean").unwrap();

        let payload = b"poisoned-via-symlink";
        let hash = ContentHash::from_bytes(*blake3::hash(payload).as_bytes());
        cas.put_bytes(hash, payload).unwrap();

        // Symlink `alias -> target/debug` + file `alias/keep` would traverse through
        // the newly created symlink and overwrite the preserved `target/debug/keep` file!
        let hostile = Manifest {
            entries: vec![
                ManifestEntry {
                    path: RelPath::parse("alias").unwrap(),
                    kind: ManifestEntryKind::Symlink {
                        target: "target/debug".to_owned(),
                    },
                },
                ManifestEntry {
                    path: RelPath::parse("alias/keep").unwrap(),
                    kind: ManifestEntryKind::File {
                        hash,
                        len: payload.len() as u64,
                        mode: 0o644,
                    },
                },
            ],
        };
        assert!(
            apply_manifest(dst_dir.path(), &cas, &hostile, &[]).is_err(),
            "manifest with symlink/descendant prefix conflict must be rejected"
        );
        assert_eq!(
            fs::read_to_string(dst_dir.path().join("target/debug/keep")).unwrap(),
            "clean",
            "preserved target/debug/keep was overwritten via symlink prefix conflict!"
        );
    }
}
