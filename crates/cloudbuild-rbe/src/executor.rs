//! Action execution abstraction, REAPI `Directory` tree materialization, and
//! `OutputDirectory` `Tree` protobuf construction.

use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use bytes::Bytes;
use cloudbuild_protocol::RouteConstraints;
use prost::Message;

use crate::cas::{CasStore, EMPTY_SHA256, digest_of, validate_digest};
use crate::proto::build::bazel::remote::execution::v2::{
    Digest, Directory, DirectoryNode, FileNode, OutputDirectory, SymlinkNode, Tree,
};

const MAX_TREE_DEPTH: usize = 64;

#[derive(Debug, Clone)]
pub struct InputFile {
    pub rel_path: String,
    pub bytes: Bytes,
    pub executable: bool,
}

#[derive(Debug, Clone)]
pub struct InputSymlink {
    pub rel_path: String,
    pub target: String,
}

#[derive(Debug, Clone, Default)]
pub struct InputTree {
    pub files: Vec<InputFile>,
    pub directories: Vec<String>,
    pub symlinks: Vec<InputSymlink>,
}

#[derive(Debug, Clone)]
pub struct ActionExecRequest {
    pub action_hash: String,
    pub command_args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub working_dir: String,
    pub input_tree: InputTree,
    /// Declared single output files (REAPI v2.0 `output_files`).
    pub output_files: Vec<String>,
    /// Declared output directories (REAPI v2.0 `output_directories`).
    pub output_directories: Vec<String>,
    /// Unified output paths (REAPI v2.1+ `output_paths`, file or directory).
    pub output_paths: Vec<String>,
    pub constraints: RouteConstraints,
    pub timeout: Option<Duration>,
}

#[derive(Debug, Clone)]
pub struct CollectedOutputFile {
    pub path: String,
    pub bytes: Bytes,
    pub executable: bool,
}

#[derive(Debug, Clone)]
pub struct CollectedOutputDir {
    pub path: String,
    pub files: Vec<CollectedOutputFile>,
    pub symlinks: Vec<InputSymlink>,
}

#[derive(Debug, Clone)]
pub struct ActionExecResult {
    pub exit_code: i32,
    pub stdout: Bytes,
    pub stderr: Bytes,
    pub output_files: Vec<CollectedOutputFile>,
    pub output_directories: Vec<CollectedOutputDir>,
    pub worker_id: String,
    pub input_fetch_start: SystemTime,
    pub input_fetch_completed: SystemTime,
    pub exec_start: SystemTime,
    pub exec_completed: SystemTime,
}

#[async_trait]
pub trait ActionExecutor: Send + Sync {
    async fn execute(&self, req: ActionExecRequest) -> Result<ActionExecResult>;
}

/// Validate a single REAPI directory entry name (must not traverse or contain path separators).
fn validate_entry_name(name: &str) -> Result<()> {
    if name.is_empty() || name == "." || name == ".." || name.contains('/') || name.contains('\\') {
        bail!("invalid REAPI directory entry name: {name:?}");
    }
    Ok(())
}

/// Structured error returned when an input blob is missing from CAS during materialization,
/// enabling `RbeService` to emit REAPI v2.2 `google.rpc.PreconditionFailure` (`type="MISSING"`)
/// so Bazel automatically uploads the missing blob and retries transparently.
#[derive(Debug, Clone)]
pub struct MissingBlobError {
    pub digest: Digest,
    pub label: String,
}

impl std::fmt::Display for MissingBlobError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "missing input blob {}/{} ({})",
            self.digest.hash, self.digest.size_bytes, self.label
        )
    }
}

impl std::error::Error for MissingBlobError {}

/// Recursively materialize a REAPI `input_root_digest` from CAS into an [`InputTree`].
pub async fn materialize_input_tree(cas: &dyn CasStore, root_digest: &Digest) -> Result<InputTree> {
    validate_digest(root_digest)?;
    let mut tree = InputTree::default();
    if root_digest.size_bytes == 0 && root_digest.hash.eq_ignore_ascii_case(EMPTY_SHA256) {
        return Ok(tree);
    }

    let mut queue: VecDeque<(String, Digest, usize)> = VecDeque::new();
    queue.push_back((String::new(), root_digest.clone(), 0));

    while let Some((prefix, digest, depth)) = queue.pop_front() {
        if depth > MAX_TREE_DEPTH {
            bail!("REAPI input directory tree exceeded max depth {MAX_TREE_DEPTH}");
        }
        let dir_bytes = cas.get_cas(&digest).await?.ok_or_else(|| {
            anyhow::Error::new(MissingBlobError {
                digest: digest.clone(),
                label: if prefix.is_empty() {
                    "input_root_digest".to_owned()
                } else {
                    prefix.clone()
                },
            })
        })?;
        let dir = Directory::decode(dir_bytes.as_ref())
            .with_context(|| format!("failed to decode Directory {}", digest.hash))?;

        for f in dir.files {
            validate_entry_name(&f.name)?;
            let f_digest = f
                .digest
                .ok_or_else(|| anyhow!("FileNode {:?} missing digest", f.name))?;
            let bytes = cas.get_cas(&f_digest).await?.ok_or_else(|| {
                anyhow::Error::new(MissingBlobError {
                    digest: f_digest.clone(),
                    label: f.name.clone(),
                })
            })?;
            let rel_path = if prefix.is_empty() {
                f.name
            } else {
                format!("{prefix}/{}", f.name)
            };
            tree.files.push(InputFile {
                rel_path,
                bytes,
                executable: f.is_executable,
            });
        }

        for sym in dir.symlinks {
            validate_entry_name(&sym.name)?;
            let rel_path = if prefix.is_empty() {
                sym.name
            } else {
                format!("{prefix}/{}", sym.name)
            };
            tree.symlinks.push(InputSymlink {
                rel_path,
                target: sym.target,
            });
        }

        for sub in dir.directories {
            validate_entry_name(&sub.name)?;
            let sub_digest = sub
                .digest
                .ok_or_else(|| anyhow!("DirectoryNode {:?} missing digest", sub.name))?;
            let sub_prefix = if prefix.is_empty() {
                sub.name
            } else {
                format!("{prefix}/{}", sub.name)
            };
            tree.directories.push(sub_prefix.clone());
            queue.push_back((sub_prefix, sub_digest, depth + 1));
        }
    }

    Ok(tree)
}

/// Collect all `Directory` messages reachable from `root_digest` (for `CAS.GetTree`).
pub async fn collect_directory_tree(
    cas: &dyn CasStore,
    root_digest: &Digest,
) -> Result<Vec<Directory>> {
    validate_digest(root_digest)?;
    let mut dirs = Vec::new();
    let mut queue = VecDeque::new();
    queue.push_back((root_digest.clone(), 0usize));

    while let Some((digest, depth)) = queue.pop_front() {
        if depth > MAX_TREE_DEPTH {
            bail!("REAPI directory tree exceeded max depth {MAX_TREE_DEPTH}");
        }
        let bytes = cas
            .get_cas(&digest)
            .await?
            .ok_or_else(|| anyhow!("missing Directory blob {}", digest.hash))?;
        let dir = Directory::decode(bytes.as_ref())
            .with_context(|| format!("failed to decode Directory {}", digest.hash))?;
        for sub in &dir.directories {
            if let Some(sub_digest) = &sub.digest {
                queue.push_back((sub_digest.clone(), depth + 1));
            }
        }
        dirs.push(dir);
    }

    Ok(dirs)
}

#[derive(Default)]
struct DirNodeBuilder {
    files: BTreeMap<String, (Digest, bool)>,
    symlinks: BTreeMap<String, String>,
    subdirs: BTreeMap<String, DirNodeBuilder>,
}

impl DirNodeBuilder {
    fn insert_file(&mut self, rel_path: &str, digest: Digest, executable: bool) {
        let parts: Vec<&str> = rel_path.split('/').filter(|s| !s.is_empty()).collect();
        if parts.is_empty() {
            return;
        }
        let mut cur = self;
        for dir in &parts[..parts.len() - 1] {
            cur = cur.subdirs.entry((*dir).to_owned()).or_default();
        }
        cur.files
            .insert(parts[parts.len() - 1].to_owned(), (digest, executable));
    }

    fn insert_symlink(&mut self, rel_path: &str, target: String) {
        let parts: Vec<&str> = rel_path.split('/').filter(|s| !s.is_empty()).collect();
        if parts.is_empty() {
            return;
        }
        let mut cur = self;
        for dir in &parts[..parts.len() - 1] {
            cur = cur.subdirs.entry((*dir).to_owned()).or_default();
        }
        cur.symlinks
            .insert(parts[parts.len() - 1].to_owned(), target);
    }

    fn build_directory(&self, children_out: &mut Vec<Directory>) -> (Directory, Digest, Bytes) {
        let mut dir_nodes = Vec::with_capacity(self.subdirs.len());
        for (name, child) in &self.subdirs {
            let (child_dir, child_digest, _bytes) = child.build_directory(children_out);
            children_out.push(child_dir);
            dir_nodes.push(DirectoryNode {
                name: name.clone(),
                digest: Some(child_digest),
            });
        }
        let file_nodes = self
            .files
            .iter()
            .map(|(name, (digest, executable))| FileNode {
                name: name.clone(),
                digest: Some(digest.clone()),
                is_executable: *executable,
                node_properties: None,
            })
            .collect();
        let symlink_nodes = self
            .symlinks
            .iter()
            .map(|(name, target)| SymlinkNode {
                name: name.clone(),
                target: target.clone(),
                node_properties: None,
            })
            .collect();

        let dir = Directory {
            files: file_nodes,
            directories: dir_nodes,
            symlinks: symlink_nodes,
            node_properties: None,
        };
        let encoded = Bytes::from(dir.encode_to_vec());
        let digest = digest_of(&encoded);
        (dir, digest, encoded)
    }
}

/// Upload all files in a collected output directory to CAS, construct the REAPI `Tree` +
/// root `Directory` protobufs, upload them to CAS, and return [`OutputDirectory`].
pub async fn upload_output_directory(
    cas: &dyn CasStore,
    dir: &CollectedOutputDir,
) -> Result<OutputDirectory> {
    let mut builder = DirNodeBuilder::default();
    let prefix = dir.path.trim_end_matches('/');

    for f in &dir.files {
        let f_digest = digest_of(&f.bytes);
        cas.put_cas(&f_digest, f.bytes.clone()).await?;
        let rel = f
            .path
            .strip_prefix(prefix)
            .map(|s| s.trim_start_matches('/'))
            .unwrap_or(&f.path);
        builder.insert_file(rel, f_digest, f.executable);
    }
    for sym in &dir.symlinks {
        let rel = sym
            .rel_path
            .strip_prefix(prefix)
            .map(|s| s.trim_start_matches('/'))
            .unwrap_or(&sym.rel_path);
        builder.insert_symlink(rel, sym.target.clone());
    }

    let mut children = Vec::new();
    let (root_dir, root_digest, root_bytes) = builder.build_directory(&mut children);

    // Upload every child Directory + root Directory + Tree to CAS so both TREE_ONLY and
    // DIRECTORY_ONLY clients can fetch cleanly.
    for child in &children {
        let enc = Bytes::from(child.encode_to_vec());
        cas.put_cas(&digest_of(&enc), enc).await?;
    }
    cas.put_cas(&root_digest, root_bytes).await?;

    let tree = Tree {
        root: Some(root_dir),
        children,
    };
    let tree_bytes = Bytes::from(tree.encode_to_vec());
    let tree_digest = digest_of(&tree_bytes);
    cas.put_cas(&tree_digest, tree_bytes).await?;

    Ok(OutputDirectory {
        path: dir.path.clone(),
        tree_digest: Some(tree_digest),
        is_topologically_sorted: true,
        root_directory_digest: Some(root_digest),
    })
}
