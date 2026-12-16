use std::collections::{HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use async_trait::async_trait;
use nfsserve::nfs::{
    fattr3, fileid3, filename3, ftype3, nfspath3, nfsstat3, nfstime3, sattr3, set_mode3, set_mtime,
    set_size3, specdata3,
};
use nfsserve::vfs::{DirEntry, NFSFileSystem, ReadDirResult, VFSCapabilities};
use parking_lot::{Mutex, RwLock};

use crate::blob_store::{BlobStore, FileInBlob, read_exact_slice, read_file_range};
use crate::manifest::{BlobEncoding, BlobHash, EntryKind, Manifest, ManifestEntry};

#[derive(Debug, Default)]
pub struct FsStats {
    pub lookups: AtomicU64,
    pub getattrs: AtomicU64,
    pub readdirs: AtomicU64,
    pub readlinks: AtomicU64,
    pub reads: AtomicU64,
    pub writes: AtomicU64,
    pub total_files_in_tree: AtomicU64,
    pub logical_tree_bytes: AtomicU64,
    pub unique_files_read: Mutex<HashSet<u64>>,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct FsStatsSnapshot {
    pub lookups: u64,
    pub getattrs: u64,
    pub readdirs: u64,
    pub readlinks: u64,
    pub reads: u64,
    pub writes: u64,
    pub total_files_in_tree: u64,
    pub unique_files_read: usize,
    pub logical_tree_bytes: u64,
}

impl FsStats {
    pub fn snapshot(&self) -> FsStatsSnapshot {
        FsStatsSnapshot {
            lookups: self.lookups.load(Ordering::Relaxed),
            getattrs: self.getattrs.load(Ordering::Relaxed),
            readdirs: self.readdirs.load(Ordering::Relaxed),
            readlinks: self.readlinks.load(Ordering::Relaxed),
            reads: self.reads.load(Ordering::Relaxed),
            writes: self.writes.load(Ordering::Relaxed),
            total_files_in_tree: self.total_files_in_tree.load(Ordering::Relaxed),
            unique_files_read: self.unique_files_read.lock().len(),
            logical_tree_bytes: self.logical_tree_bytes.load(Ordering::Relaxed),
        }
    }
}

#[derive(Clone)]
enum FileBacking {
    Blob {
        blob_hash: BlobHash,
        encoding: BlobEncoding,
        blob_offset: u64,
        size: u64,
    },
    Dirty {
        path: PathBuf,
        size: u64,
    },
}

enum InodeKind {
    Dir { children: HashMap<Vec<u8>, u64> },
    File(FileBacking),
    Symlink { target: Vec<u8> },
}

struct Inode {
    id: u64,
    parent_id: u64,
    mode: u32,
    mtime: nfstime3,
    kind: InodeKind,
}

struct TreeState {
    inodes: HashMap<u64, Inode>,
    next_id: u64,
}

#[derive(Clone)]
pub struct CloudCacheFs {
    tree: Arc<RwLock<TreeState>>,
    blobs: Arc<BlobStore>,
    dirty_dir: PathBuf,
    cow_seq: Arc<AtomicU64>,
    uid: u32,
    gid: u32,
    pub stats: Arc<FsStats>,
}

impl std::fmt::Debug for CloudCacheFs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CloudCacheFs")
            .field("dirty_dir", &self.dirty_dir)
            .field("uid", &self.uid)
            .field("gid", &self.gid)
            .finish_non_exhaustive()
    }
}

impl CloudCacheFs {
    pub fn from_manifest(
        manifest: Manifest,
        blobs: Arc<BlobStore>,
        dirty_dir: PathBuf,
    ) -> Result<Self> {
        fs::create_dir_all(&dirty_dir)?;
        let mut inodes: HashMap<u64, Inode> = HashMap::with_capacity(manifest.entries.len());
        let mut max_id = 1u64;
        let mut file_count = 0u64;
        let mut logical_bytes = 0u64;

        for e in &manifest.entries {
            max_id = max_id.max(e.id);
            let kind = match &e.kind {
                EntryKind::Dir => InodeKind::Dir {
                    children: HashMap::new(),
                },
                EntryKind::File {
                    blob_hash,
                    encoding,
                    blob_offset,
                    size,
                } => {
                    file_count += 1;
                    logical_bytes += *size;
                    InodeKind::File(FileBacking::Blob {
                        blob_hash: *blob_hash,
                        encoding: *encoding,
                        blob_offset: *blob_offset,
                        size: *size,
                    })
                }
                EntryKind::Symlink { target } => InodeKind::Symlink {
                    target: target.clone(),
                },
            };
            inodes.insert(
                e.id,
                Inode {
                    id: e.id,
                    parent_id: e.parent_id,
                    mode: e.mode,
                    mtime: nfstime3 {
                        seconds: e.mtime_secs,
                        nseconds: e.mtime_nanos,
                    },
                    kind,
                },
            );
        }

        for e in &manifest.entries {
            if e.id == 1 {
                continue;
            }
            if let Some(parent) = inodes.get_mut(&e.parent_id)
                && let InodeKind::Dir { children } = &mut parent.kind
            {
                children.insert(e.name.clone(), e.id);
            }
        }

        let Owner { uid, gid } = current_owner();
        let stats = FsStats::default();
        stats
            .total_files_in_tree
            .store(file_count, Ordering::Relaxed);
        stats
            .logical_tree_bytes
            .store(logical_bytes, Ordering::Relaxed);

        Ok(Self {
            tree: Arc::new(RwLock::new(TreeState {
                inodes,
                next_id: max_id + 1,
            })),
            blobs,
            dirty_dir,
            cow_seq: Arc::new(AtomicU64::new(1)),
            uid,
            gid,
            stats: Arc::new(stats),
        })
    }

    pub async fn commit_to_manifest(&self) -> Result<Manifest> {
        let mut committed: HashMap<u64, (BlobHash, u64)> = HashMap::new();
        loop {
            let pending: Vec<(u64, PathBuf)> = {
                let tree = self.tree.read();
                tree.inodes
                    .values()
                    .filter_map(|inode| {
                        if committed.contains_key(&inode.id) {
                            return None;
                        }
                        inode.kind.dirty_path().map(|path| (inode.id, path.clone()))
                    })
                    .collect()
            };

            for (id, path) in pending {
                let bytes = match tokio::fs::read(&path).await {
                    Ok(b) => b,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(e.into()),
                };
                let size = bytes.len() as u64;
                let hash = self.blobs.store_bytes(bytes).await?;
                committed.insert(id, (hash, size));
            }

            let tree = self.tree.read();
            let has_uncommitted = tree.inodes.values().any(|inode| {
                inode.kind.dirty_path().is_some() && !committed.contains_key(&inode.id)
            });
            if has_uncommitted {
                continue;
            }

            let mut entries = Vec::with_capacity(tree.inodes.len());
            let mut stack = vec![(1u64, 1u64, Vec::new())];
            while let Some((id, parent_id, name)) = stack.pop() {
                let Some(inode) = tree.inodes.get(&id) else {
                    continue;
                };
                let kind = match &inode.kind {
                    InodeKind::Dir { children } => {
                        for (cname, &cid) in children {
                            stack.push((cid, id, cname.clone()));
                        }
                        EntryKind::Dir
                    }
                    InodeKind::File(FileBacking::Blob {
                        blob_hash,
                        encoding,
                        blob_offset,
                        size,
                    }) => EntryKind::File {
                        blob_hash: *blob_hash,
                        encoding: *encoding,
                        blob_offset: *blob_offset,
                        size: *size,
                    },
                    InodeKind::File(FileBacking::Dirty { .. }) => {
                        let (blob_hash, size) = committed[&id];
                        EntryKind::File {
                            blob_hash,
                            encoding: BlobEncoding::Raw,
                            blob_offset: 0,
                            size,
                        }
                    }
                    InodeKind::Symlink { target } => EntryKind::Symlink {
                        target: target.clone(),
                    },
                };
                entries.push(ManifestEntry {
                    id,
                    parent_id,
                    name,
                    mode: inode.mode,
                    mtime_secs: inode.mtime.seconds,
                    mtime_nanos: inode.mtime.nseconds,
                    kind,
                });
            }
            return Ok(Manifest { entries });
        }
    }

    fn inode_attr(&self, inode: &Inode) -> fattr3 {
        let (ftype, size, nlink) = match &inode.kind {
            InodeKind::Dir { children } => (ftype3::NF3DIR, 4096, 2 + children.len() as u32),
            InodeKind::File(FileBacking::Blob { size, .. }) => (ftype3::NF3REG, *size, 1),
            InodeKind::File(FileBacking::Dirty { size, .. }) => (ftype3::NF3REG, *size, 1),
            InodeKind::Symlink { target } => (ftype3::NF3LNK, target.len() as u64, 1),
        };
        fattr3 {
            ftype,
            mode: inode.mode,
            nlink,
            uid: self.uid,
            gid: self.gid,
            size,
            used: size,
            rdev: specdata3::default(),
            fsid: 1,
            fileid: inode.id,
            atime: inode.mtime,
            mtime: inode.mtime,
            ctime: inode.mtime,
        }
    }

    fn dirty_path(&self, id: u64) -> PathBuf {
        self.dirty_dir.join(format!("{id}"))
    }

    async fn ensure_dirty(&self, id: u64) -> Result<PathBuf, nfsstat3> {
        let file = {
            let tree = self.tree.read();
            let inode = tree.inodes.get(&id).ok_or(nfsstat3::NFS3ERR_NOENT)?;
            match &inode.kind {
                InodeKind::File(FileBacking::Dirty { path, .. }) => return Ok(path.clone()),
                InodeKind::File(FileBacking::Blob {
                    blob_hash,
                    encoding,
                    blob_offset,
                    size,
                }) => FileInBlob {
                    blob: *blob_hash,
                    encoding: *encoding,
                    blob_offset: *blob_offset,
                    size: *size,
                },
                InodeKind::Dir { .. } | InodeKind::Symlink { .. } => {
                    return Err(nfsstat3::NFS3ERR_ISDIR);
                }
            }
        };
        // Stage copy-on-write materialization into a unique temp file so concurrent writes
        // racing on the same clean inode can never overwrite a winner's dirty file.
        let seq = self.cow_seq.fetch_add(1, Ordering::Relaxed);
        let tmp = self.dirty_dir.join(format!("{id}.cow.{seq}"));
        if let Err(err) = self.copy_out(file, &tmp).await {
            let _ = tokio::fs::remove_file(&tmp).await;
            return Err(err);
        }
        match self.install_dirty(id, &tmp, file.size) {
            Ok(Installed::Ours(path)) => Ok(path),
            Ok(Installed::Theirs(path)) => {
                let _ = tokio::fs::remove_file(&tmp).await;
                Ok(path)
            }
            Err(err) => {
                let _ = tokio::fs::remove_file(&tmp).await;
                Err(err)
            }
        }
    }

    /// Writes a file's current contents from its blob to `dest`.
    async fn copy_out(&self, file: FileInBlob, dest: &Path) -> Result<(), nfsstat3> {
        let io = |_| nfsstat3::NFS3ERR_IO;
        if file.size == 0 {
            return tokio::fs::write(dest, &[]).await.map_err(io);
        }
        let src = self
            .blobs
            .ensure_local(file.blob, file.encoding)
            .await
            .map_err(|_| nfsstat3::NFS3ERR_IO)?;
        let whole_blob = file.blob_offset == 0
            && tokio::fs::metadata(&src)
                .await
                .map(|m| m.len())
                .unwrap_or(0)
                == file.size;
        if whole_blob {
            return tokio::fs::copy(&src, dest).await.map(|_| ()).map_err(io);
        }
        let bytes = tokio::task::spawn_blocking(move || {
            read_exact_slice(&src, file.blob_offset, file.size as usize)
        })
        .await
        .map_err(|_| nfsstat3::NFS3ERR_IO)?
        .map_err(|_| nfsstat3::NFS3ERR_IO)?;
        tokio::fs::write(dest, &bytes).await.map_err(io)
    }

    /// Makes the copy at `tmp` the inode's dirty file, unless a concurrent write got there first.
    fn install_dirty(&self, id: u64, tmp: &Path, size: u64) -> Result<Installed, nfsstat3> {
        let dst = self.dirty_path(id);
        let mut tree = self.tree.write();
        let inode = tree.inodes.get_mut(&id).ok_or(nfsstat3::NFS3ERR_NOENT)?;
        match &inode.kind {
            InodeKind::File(FileBacking::Dirty { path, .. }) => Ok(Installed::Theirs(path.clone())),
            InodeKind::File(FileBacking::Blob { .. }) => {
                fs::rename(tmp, &dst).map_err(|_| nfsstat3::NFS3ERR_IO)?;
                inode.kind = InodeKind::File(FileBacking::Dirty {
                    path: dst.clone(),
                    size,
                });
                Ok(Installed::Ours(dst))
            }
            InodeKind::Dir { .. } | InodeKind::Symlink { .. } => Err(nfsstat3::NFS3ERR_ISDIR),
        }
    }

    /// Atomically creates a file (or truncates an existing regular file when `!exclusive`),
    /// initializing the empty backing file before releasing the tree write lock.
    fn create_inner(
        &self,
        dirid: fileid3,
        filename: &filename3,
        attr: sattr3,
        exclusive: bool,
    ) -> Result<(fileid3, fattr3), nfsstat3> {
        let name = filename.as_ref().to_vec();
        let mode = match attr.mode {
            set_mode3::mode(m) => m & 0o7777,
            set_mode3::Void => 0o644,
        };
        let mut tree = self.tree.write();
        let existing_id = {
            let dir = tree.inodes.get(&dirid).ok_or(nfsstat3::NFS3ERR_NOENT)?;
            dir.kind.children()?.get(&name).copied()
        };

        if let Some(id) = existing_id {
            if exclusive {
                return Err(nfsstat3::NFS3ERR_EXIST);
            }
            let Some(inode) = tree.inodes.get(&id) else {
                return Err(nfsstat3::NFS3ERR_NOENT);
            };
            if matches!(inode.kind, InodeKind::Dir { .. }) {
                return Err(nfsstat3::NFS3ERR_ISDIR);
            }
            let dirty_path = self.dirty_path(id);
            fs::write(&dirty_path, []).map_err(|_| nfsstat3::NFS3ERR_IO)?;
            let inode = tree.inodes.get_mut(&id).ok_or(nfsstat3::NFS3ERR_NOENT)?;
            inode.kind = InodeKind::File(FileBacking::Dirty {
                path: dirty_path,
                size: 0,
            });
            inode.mtime = now_nfstime();
            return Ok((id, self.inode_attr(inode)));
        }

        let id = tree.next_id;
        let dirty_path = self.dirty_path(id);
        fs::write(&dirty_path, []).map_err(|_| nfsstat3::NFS3ERR_IO)?;
        tree.next_id += 1;
        let now = now_nfstime();
        tree.inodes.insert(
            id,
            Inode {
                id,
                parent_id: dirid,
                mode,
                mtime: now,
                kind: InodeKind::File(FileBacking::Dirty {
                    path: dirty_path,
                    size: 0,
                }),
            },
        );
        if let Some(dir) = tree.inodes.get_mut(&dirid)
            && let InodeKind::Dir { children } = &mut dir.kind
        {
            children.insert(name, id);
            dir.mtime = now;
        }
        let fattr = self.inode_attr(&tree.inodes[&id]);
        Ok((id, fattr))
    }
}

/// Whose copy became an inode's dirty file.
enum Installed {
    Ours(PathBuf),
    Theirs(PathBuf),
}

impl InodeKind {
    /// The local copy of a file written through the mount, if this is one.
    fn dirty_path(&self) -> Option<&PathBuf> {
        match self {
            InodeKind::File(FileBacking::Dirty { path, .. }) => Some(path),
            InodeKind::File(FileBacking::Blob { .. })
            | InodeKind::Dir { .. }
            | InodeKind::Symlink { .. } => None,
        }
    }

    /// A directory's children, or `NFS3ERR_NOTDIR`.
    fn children(&self) -> Result<&HashMap<Vec<u8>, u64>, nfsstat3> {
        match self {
            InodeKind::Dir { children } => Ok(children),
            InodeKind::File(_) | InodeKind::Symlink { .. } => Err(nfsstat3::NFS3ERR_NOTDIR),
        }
    }
}

#[async_trait]
impl NFSFileSystem for CloudCacheFs {
    fn capabilities(&self) -> VFSCapabilities {
        VFSCapabilities::ReadWrite
    }

    fn root_dir(&self) -> fileid3 {
        1
    }

    async fn lookup(&self, dirid: fileid3, filename: &filename3) -> Result<fileid3, nfsstat3> {
        self.stats.lookups.fetch_add(1, Ordering::Relaxed);
        let name: &[u8] = filename.as_ref();
        let tree = self.tree.read();
        let dir = tree.inodes.get(&dirid).ok_or(nfsstat3::NFS3ERR_NOENT)?;
        if name == b"." {
            return Ok(dirid);
        }
        if name == b".." {
            return Ok(dir.parent_id);
        }
        dir.kind
            .children()?
            .get(name)
            .copied()
            .ok_or(nfsstat3::NFS3ERR_NOENT)
    }

    async fn getattr(&self, id: fileid3) -> Result<fattr3, nfsstat3> {
        self.stats.getattrs.fetch_add(1, Ordering::Relaxed);
        let tree = self.tree.read();
        let inode = tree.inodes.get(&id).ok_or(nfsstat3::NFS3ERR_NOENT)?;
        Ok(self.inode_attr(inode))
    }

    async fn setattr(&self, id: fileid3, setattr: sattr3) -> Result<fattr3, nfsstat3> {
        if let set_size3::size(new_size) = setattr.size {
            let dirty_path = self.ensure_dirty(id).await?;
            tokio::task::spawn_blocking(move || -> std::io::Result<()> {
                let f = OpenOptions::new().write(true).open(&dirty_path)?;
                f.set_len(new_size)
            })
            .await
            .map_err(|_| nfsstat3::NFS3ERR_IO)?
            .map_err(|_| nfsstat3::NFS3ERR_IO)?;

            let mut tree = self.tree.write();
            if let Some(inode) = tree.inodes.get_mut(&id)
                && let InodeKind::File(FileBacking::Dirty { size, .. }) = &mut inode.kind
            {
                *size = new_size;
            }
        }

        let mut tree = self.tree.write();
        let inode = tree.inodes.get_mut(&id).ok_or(nfsstat3::NFS3ERR_NOENT)?;
        if let set_mode3::mode(m) = setattr.mode {
            inode.mode = m & 0o7777;
        }
        match setattr.mtime {
            set_mtime::DONT_CHANGE => {}
            set_mtime::SET_TO_SERVER_TIME => inode.mtime = now_nfstime(),
            set_mtime::SET_TO_CLIENT_TIME(t) => inode.mtime = t,
        }
        Ok(self.inode_attr(inode))
    }

    async fn read(
        &self,
        id: fileid3,
        offset: u64,
        count: u32,
    ) -> Result<(Vec<u8>, bool), nfsstat3> {
        self.stats.reads.fetch_add(1, Ordering::Relaxed);
        self.stats.unique_files_read.lock().insert(id);

        let backing = {
            let tree = self.tree.read();
            let inode = tree.inodes.get(&id).ok_or(nfsstat3::NFS3ERR_NOENT)?;
            match &inode.kind {
                InodeKind::File(b) => b.clone(),
                InodeKind::Dir { .. } => return Err(nfsstat3::NFS3ERR_ISDIR),
                InodeKind::Symlink { .. } => return Err(nfsstat3::NFS3ERR_INVAL),
            }
        };

        match backing {
            FileBacking::Blob {
                blob_hash,
                encoding,
                blob_offset,
                size,
            } => {
                if size == 0 || offset >= size {
                    return Ok((Vec::new(), true));
                }
                let data = self
                    .blobs
                    .read_slice(
                        FileInBlob {
                            blob: blob_hash,
                            encoding,
                            blob_offset,
                            size,
                        },
                        offset,
                        count,
                    )
                    .await
                    .map_err(|e| {
                        eprintln!("read error for blob {blob_hash:?}: {e:#}");
                        nfsstat3::NFS3ERR_IO
                    })?;
                let eof = offset + data.len() as u64 >= size;
                Ok((data, eof))
            }
            FileBacking::Dirty { path, size } => {
                if size == 0 || offset >= size {
                    return Ok((Vec::new(), true));
                }
                let data =
                    tokio::task::spawn_blocking(move || read_file_range(&path, offset, count))
                        .await
                        .map_err(|_| nfsstat3::NFS3ERR_IO)?
                        .map_err(|_| nfsstat3::NFS3ERR_IO)?;
                let eof = offset + data.len() as u64 >= size;
                Ok((data, eof))
            }
        }
    }

    async fn write(&self, id: fileid3, offset: u64, data: &[u8]) -> Result<fattr3, nfsstat3> {
        self.stats.writes.fetch_add(1, Ordering::Relaxed);
        let dirty_path = self.ensure_dirty(id).await?;
        let owned = data.to_vec();
        let end_pos = offset + owned.len() as u64;
        tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            let f = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .open(&dirty_path)?;
            f.write_all_at(&owned, offset)
        })
        .await
        .map_err(|_| nfsstat3::NFS3ERR_IO)?
        .map_err(|_| nfsstat3::NFS3ERR_IO)?;

        let mut tree = self.tree.write();
        let inode = tree.inodes.get_mut(&id).ok_or(nfsstat3::NFS3ERR_NOENT)?;
        if let InodeKind::File(FileBacking::Dirty { size, .. }) = &mut inode.kind
            && end_pos > *size
        {
            *size = end_pos;
        }
        inode.mtime = now_nfstime();
        Ok(self.inode_attr(inode))
    }

    async fn create(
        &self,
        dirid: fileid3,
        filename: &filename3,
        attr: sattr3,
    ) -> Result<(fileid3, fattr3), nfsstat3> {
        self.create_inner(dirid, filename, attr, false)
    }

    async fn create_exclusive(
        &self,
        dirid: fileid3,
        filename: &filename3,
    ) -> Result<fileid3, nfsstat3> {
        let (id, _) = self.create_inner(dirid, filename, sattr3::default(), true)?;
        Ok(id)
    }

    async fn mkdir(
        &self,
        dirid: fileid3,
        dirname: &filename3,
    ) -> Result<(fileid3, fattr3), nfsstat3> {
        let name = dirname.as_ref().to_vec();
        let mut tree = self.tree.write();
        let exists = match tree.inodes.get(&dirid) {
            Some(Inode {
                kind: InodeKind::Dir { children },
                ..
            }) => children.contains_key(&name),
            Some(_) => return Err(nfsstat3::NFS3ERR_NOTDIR),
            None => return Err(nfsstat3::NFS3ERR_NOENT),
        };
        if exists {
            return Err(nfsstat3::NFS3ERR_EXIST);
        }

        let id = tree.next_id;
        tree.next_id += 1;
        let now = now_nfstime();
        tree.inodes.insert(
            id,
            Inode {
                id,
                parent_id: dirid,
                mode: 0o755,
                mtime: now,
                kind: InodeKind::Dir {
                    children: HashMap::new(),
                },
            },
        );
        if let Some(dir) = tree.inodes.get_mut(&dirid)
            && let InodeKind::Dir { children } = &mut dir.kind
        {
            children.insert(name, id);
            dir.mtime = now;
        }
        let attr = self.inode_attr(&tree.inodes[&id]);
        Ok((id, attr))
    }

    async fn remove(&self, dirid: fileid3, filename: &filename3) -> Result<(), nfsstat3> {
        let name = filename.as_ref();
        let dirty_to_unlink = {
            let mut tree = self.tree.write();
            let target_id = match tree.inodes.get(&dirid) {
                Some(Inode {
                    kind: InodeKind::Dir { children },
                    ..
                }) => children.get(name).copied().ok_or(nfsstat3::NFS3ERR_NOENT)?,
                Some(_) => return Err(nfsstat3::NFS3ERR_NOTDIR),
                None => return Err(nfsstat3::NFS3ERR_NOENT),
            };

            if let Some(Inode {
                kind: InodeKind::Dir { children },
                ..
            }) = tree.inodes.get(&target_id)
                && !children.is_empty()
            {
                return Err(nfsstat3::NFS3ERR_NOTEMPTY);
            }

            if let Some(dir) = tree.inodes.get_mut(&dirid)
                && let InodeKind::Dir { children } = &mut dir.kind
            {
                children.remove(name);
                dir.mtime = now_nfstime();
            }

            tree.inodes
                .remove(&target_id)
                .and_then(|inode| inode.kind.dirty_path().cloned())
        };

        if let Some(p) = dirty_to_unlink {
            let _ = tokio::fs::remove_file(&p).await;
        }
        Ok(())
    }

    async fn rename(
        &self,
        from_dirid: fileid3,
        from_filename: &filename3,
        to_dirid: fileid3,
        to_filename: &filename3,
    ) -> Result<(), nfsstat3> {
        let from_name = from_filename.as_ref();
        let to_name = to_filename.as_ref().to_vec();
        let replaced_dirty = {
            let mut tree = self.tree.write();
            // Validate source, destination, cycle, and replacement rules BEFORE mutating the tree.
            let moved_id = match tree.inodes.get(&from_dirid) {
                Some(Inode {
                    kind: InodeKind::Dir { children },
                    ..
                }) => children
                    .get(from_name)
                    .copied()
                    .ok_or(nfsstat3::NFS3ERR_NOENT)?,
                Some(_) => return Err(nfsstat3::NFS3ERR_NOTDIR),
                None => return Err(nfsstat3::NFS3ERR_NOENT),
            };
            let existing_dest = match tree.inodes.get(&to_dirid) {
                Some(Inode {
                    kind: InodeKind::Dir { children },
                    ..
                }) => children.get(&to_name).copied(),
                Some(_) => return Err(nfsstat3::NFS3ERR_NOTDIR),
                None => return Err(nfsstat3::NFS3ERR_NOENT),
            };
            let moved_is_dir = tree
                .inodes
                .get(&moved_id)
                .is_some_and(|n| matches!(n.kind, InodeKind::Dir { .. }));
            if moved_is_dir {
                let mut cur = to_dirid;
                loop {
                    if cur == moved_id {
                        return Err(nfsstat3::NFS3ERR_INVAL);
                    }
                    match tree.inodes.get(&cur) {
                        Some(n) if n.parent_id != cur && cur != 1 => cur = n.parent_id,
                        _ => break,
                    }
                }
            }
            if let Some(old_id) = existing_dest {
                if old_id == moved_id {
                    return Ok(());
                }
                match (tree.inodes.get(&old_id).map(|n| &n.kind), moved_is_dir) {
                    (Some(InodeKind::Dir { children }), true) if !children.is_empty() => {
                        return Err(nfsstat3::NFS3ERR_NOTEMPTY);
                    }
                    (Some(InodeKind::Dir { .. }), false) => return Err(nfsstat3::NFS3ERR_ISDIR),
                    (Some(InodeKind::Dir { .. }), true) => {}
                    (Some(_), true) => return Err(nfsstat3::NFS3ERR_NOTDIR),
                    _ => {}
                }
            }

            let now = now_nfstime();
            if let Some(Inode {
                kind: InodeKind::Dir { children },
                mtime,
                ..
            }) = tree.inodes.get_mut(&from_dirid)
            {
                children.remove(from_name);
                *mtime = now;
            }
            let replaced_id = if let Some(Inode {
                kind: InodeKind::Dir { children },
                mtime,
                ..
            }) = tree.inodes.get_mut(&to_dirid)
            {
                *mtime = now;
                children.insert(to_name, moved_id)
            } else {
                None
            };
            if let Some(moved) = tree.inodes.get_mut(&moved_id) {
                moved.parent_id = to_dirid;
            }
            if let Some(old_id) = replaced_id
                && old_id != moved_id
            {
                tree.inodes
                    .remove(&old_id)
                    .and_then(|inode| inode.kind.dirty_path().cloned())
            } else {
                None
            }
        };

        if let Some(p) = replaced_dirty {
            let _ = tokio::fs::remove_file(&p).await;
        }
        Ok(())
    }

    async fn readdir(
        &self,
        dirid: fileid3,
        start_after: fileid3,
        max_entries: usize,
    ) -> Result<ReadDirResult, nfsstat3> {
        self.stats.readdirs.fetch_add(1, Ordering::Relaxed);
        let tree = self.tree.read();
        let dir = tree.inodes.get(&dirid).ok_or(nfsstat3::NFS3ERR_NOENT)?;
        let InodeKind::Dir { children } = &dir.kind else {
            return Err(nfsstat3::NFS3ERR_NOTDIR);
        };

        let mut list: Vec<(u64, &Vec<u8>)> = children
            .iter()
            .filter_map(|(name, &cid)| (cid > start_after).then_some((cid, name)))
            .collect();
        list.sort_unstable_by_key(|&(cid, _)| cid);

        let end = list.len() <= max_entries;
        let entries = list
            .into_iter()
            .take(max_entries)
            .filter_map(|(cid, name)| {
                let inode = tree.inodes.get(&cid)?;
                Some(DirEntry {
                    fileid: cid,
                    name: name.as_slice().into(),
                    attr: self.inode_attr(inode),
                })
            })
            .collect();

        Ok(ReadDirResult { entries, end })
    }

    async fn symlink(
        &self,
        dirid: fileid3,
        linkname: &filename3,
        symlink: &nfspath3,
        attr: &sattr3,
    ) -> Result<(fileid3, fattr3), nfsstat3> {
        let name = linkname.as_ref().to_vec();
        let target = symlink.as_ref().to_vec();
        let mode = match attr.mode {
            set_mode3::mode(m) => m & 0o7777,
            set_mode3::Void => 0o777,
        };
        let mut tree = self.tree.write();
        let id = tree.next_id;
        tree.next_id += 1;
        let now = now_nfstime();
        tree.inodes.insert(
            id,
            Inode {
                id,
                parent_id: dirid,
                mode,
                mtime: now,
                kind: InodeKind::Symlink { target },
            },
        );
        match tree.inodes.get_mut(&dirid) {
            Some(Inode {
                kind: InodeKind::Dir { children },
                mtime,
                ..
            }) => {
                children.insert(name, id);
                *mtime = now;
            }
            Some(_) => return Err(nfsstat3::NFS3ERR_NOTDIR),
            None => return Err(nfsstat3::NFS3ERR_NOENT),
        }
        let fattr = self.inode_attr(&tree.inodes[&id]);
        Ok((id, fattr))
    }

    async fn readlink(&self, id: fileid3) -> Result<nfspath3, nfsstat3> {
        self.stats.readlinks.fetch_add(1, Ordering::Relaxed);
        let tree = self.tree.read();
        let inode = tree.inodes.get(&id).ok_or(nfsstat3::NFS3ERR_NOENT)?;
        match &inode.kind {
            InodeKind::Symlink { target } => Ok(target.as_slice().into()),
            InodeKind::Dir { .. } | InodeKind::File(_) => Err(nfsstat3::NFS3ERR_INVAL),
        }
    }
}

fn now_nfstime() -> nfstime3 {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    nfstime3 {
        seconds: dur.as_secs() as u32,
        nseconds: dur.subsec_nanos(),
    }
}

/// Who owns the files a mount shows: the user running it.
struct Owner {
    uid: u32,
    gid: u32,
}

fn current_owner() -> Owner {
    // SAFETY: getuid and getgid take no arguments, touch no memory, and always succeed.
    let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
    Owner { uid, gid }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blob_store::HttpAuth;

    fn test_fs(label: &str) -> (tempfile::TempDir, CloudCacheFs) {
        let dir = tempfile::Builder::new()
            .prefix(&format!("cloudbuild-vfs-{label}-"))
            .tempdir()
            .unwrap();
        let blobs = Arc::new(
            BlobStore::new(
                dir.path().join("blobs"),
                32 * 1024 * 1024,
                None,
                &HttpAuth::default(),
            )
            .unwrap(),
        );
        let manifest = Manifest {
            entries: vec![ManifestEntry {
                id: 1,
                parent_id: 1,
                name: Vec::new(),
                mode: 0o755,
                mtime_secs: 0,
                mtime_nanos: 0,
                kind: EntryKind::Dir,
            }],
        };
        let fs = CloudCacheFs::from_manifest(manifest, blobs, dir.path().join("dirty")).unwrap();
        (dir, fs)
    }

    fn fname(s: &str) -> filename3 {
        s.as_bytes().into()
    }

    #[tokio::test]
    async fn rename_error_preserves_source_and_directory_invariants() {
        let (_dir, fs) = test_fs("rename");
        let (a_id, _) = fs.create(1, &fname("a"), sattr3::default()).await.unwrap();
        fs.write(a_id, 0, b"keep-me").await.unwrap();
        let (sub_id, _) = fs.mkdir(1, &fname("sub")).await.unwrap();
        let (child_id, _) = fs
            .create(sub_id, &fname("child"), sattr3::default())
            .await
            .unwrap();
        fs.write(child_id, 0, b"child-data").await.unwrap();

        // 1. Renaming into a non-existent destination directory must fail WITHOUT losing `a`.
        assert!(matches!(
            fs.rename(1, &fname("a"), 999_999, &fname("x")).await,
            Err(nfsstat3::NFS3ERR_NOENT)
        ));
        assert_eq!(fs.lookup(1, &fname("a")).await.ok(), Some(a_id));

        // 2. Renaming into a non-directory destination must fail WITHOUT losing `a`.
        assert!(matches!(
            fs.rename(1, &fname("a"), a_id, &fname("x")).await,
            Err(nfsstat3::NFS3ERR_NOTDIR)
        ));
        assert_eq!(fs.lookup(1, &fname("a")).await.ok(), Some(a_id));

        // 3. Renaming a directory into itself must fail WITHOUT detaching `sub`.
        assert!(matches!(
            fs.rename(1, &fname("sub"), sub_id, &fname("loop")).await,
            Err(nfsstat3::NFS3ERR_INVAL)
        ));
        assert_eq!(fs.lookup(1, &fname("sub")).await.ok(), Some(sub_id));

        // 4. Renaming a file over an existing directory must fail WITHOUT clobbering `sub`.
        assert!(matches!(
            fs.rename(1, &fname("a"), 1, &fname("sub")).await,
            Err(nfsstat3::NFS3ERR_ISDIR)
        ));
        assert_eq!(fs.lookup(1, &fname("a")).await.ok(), Some(a_id));
        assert_eq!(fs.lookup(1, &fname("sub")).await.ok(), Some(sub_id));
        assert_eq!(
            fs.lookup(sub_id, &fname("child")).await.ok(),
            Some(child_id)
        );

        // 5. Renaming a directory over a non-empty directory must fail with NFS3ERR_NOTEMPTY.
        let (empty_dir, _) = fs.mkdir(1, &fname("empty")).await.unwrap();
        assert!(matches!(
            fs.rename(1, &fname("empty"), 1, &fname("sub")).await,
            Err(nfsstat3::NFS3ERR_NOTEMPTY)
        ));
        assert_eq!(fs.lookup(1, &fname("empty")).await.ok(), Some(empty_dir));
        assert_eq!(
            fs.lookup(sub_id, &fname("child")).await.ok(),
            Some(child_id)
        );
    }

    #[tokio::test]
    async fn create_never_clobbers_directory_and_exclusive_create_is_atomic() {
        let (_dir, fs) = test_fs("create");
        let (sub_id, _) = fs.mkdir(1, &fname("sub")).await.unwrap();
        let (child_id, _) = fs
            .create(sub_id, &fname("child"), sattr3::default())
            .await
            .unwrap();

        // Calling `create` on an existing directory must fail with ISDIR and preserve children.
        assert!(matches!(
            fs.create(1, &fname("sub"), sattr3::default()).await,
            Err(nfsstat3::NFS3ERR_ISDIR)
        ));
        let attr = fs.getattr(sub_id).await.unwrap();
        assert!(matches!(attr.ftype, ftype3::NF3DIR));
        assert_eq!(
            fs.lookup(sub_id, &fname("child")).await.ok(),
            Some(child_id)
        );

        // Concurrent `create_exclusive` calls on the same name must admit exactly one winner.
        for round in 0..32 {
            let name = format!("lock-{round}");
            let mut tasks = Vec::new();
            for _ in 0..8 {
                let fs_c = fs.clone();
                let n = name.clone();
                tasks.push(tokio::spawn(async move {
                    fs_c.create_exclusive(1, &fname(&n)).await
                }));
            }
            let mut winners = 0usize;
            for t in tasks {
                if t.await.unwrap().is_ok() {
                    winners += 1;
                }
            }
            assert_eq!(
                winners, 1,
                "round {round}: O_EXCL must allow exactly 1 winner"
            );
        }
    }

    #[tokio::test]
    async fn commit_to_manifest_handles_concurrent_creates_without_panicking() {
        let (_dir, fs) = test_fs("commit");
        for i in 0..16 {
            let (id, _) = fs
                .create(1, &fname(&format!("seed-{i}")), sattr3::default())
                .await
                .unwrap();
            fs.write(id, 0, &vec![b'A' + (i as u8); 4096])
                .await
                .unwrap();
        }

        let fs_writer = fs.clone();
        let writer = tokio::spawn(async move {
            for i in 0..40 {
                let name = format!("race-{i}");
                let (id, _) = fs_writer
                    .create(1, &fname(&name), sattr3::default())
                    .await
                    .unwrap();
                fs_writer.write(id, 0, b"concurrent-write").await.unwrap();
                if i % 3 == 0 {
                    let _ = fs_writer.remove(1, &fname(&name)).await;
                }
            }
        });

        for _ in 0..10 {
            let manifest = fs
                .commit_to_manifest()
                .await
                .expect("commit_to_manifest must succeed under concurrent writes");
            assert!(!manifest.entries.is_empty());
        }
        writer.await.unwrap();
    }
}
