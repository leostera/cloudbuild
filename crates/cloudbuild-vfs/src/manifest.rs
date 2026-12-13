use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{BufReader, BufWriter, Read, Write};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
pub use cloudbuild_vfs_core::BlobHash;
use walkdir::WalkDir;

const MAGIC: &[u8; 8] = b"CCFS0003";
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];
const ZSTD_LEVEL: i32 = 3;
/// Skip compression on tiny payloads where the zstd frame header adds overhead.
const COMPRESS_MIN_BYTES: usize = 256;

/// Files larger than this stay standalone blobs (so reading a package's package.json
/// never downloads a 130 MiB native binary like workerd).
const PACK_FILE_MAX_BYTES: u64 = 2 * 1024 * 1024;
/// Maximum assembled uncompressed size of a single package pack blob.
const PACK_TARGET_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum BlobEncoding {
    Raw = 0,
    Zstd = 1,
}

impl BlobEncoding {
    fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(Self::Raw),
            1 => Ok(Self::Zstd),
            other => bail!("unknown blob encoding tag {other}"),
        }
    }
}

#[derive(Clone, Debug)]
pub enum EntryKind {
    Dir,
    /// File bytes live at `[blob_offset .. blob_offset + size]` inside the (decompressed if Zstd)
    /// content of `b/<blob_hash>`. `blob_hash` is ALWAYS `blake3(wire_bytes)` stored in R2.
    File {
        blob_hash: BlobHash,
        encoding: BlobEncoding,
        blob_offset: u64,
        size: u64,
    },
    Symlink {
        target: Vec<u8>,
    },
}

#[derive(Clone, Debug)]
pub struct ManifestEntry {
    pub id: u64,
    pub parent_id: u64,
    pub name: Vec<u8>,
    pub mode: u32,
    pub mtime_secs: u32,
    pub mtime_nanos: u32,
    pub kind: EntryKind,
}

#[derive(Clone, Debug)]
pub struct Manifest {
    pub entries: Vec<ManifestEntry>,
}

#[derive(Debug, Default)]
pub struct IngestReport {
    pub dir_count: u64,
    pub file_count: u64,
    pub symlink_count: u64,
    pub logical_bytes: u64,
    pub unique_blobs_in_tree: u64,
    pub unique_raw_bytes_in_tree: u64,
    pub unique_bytes_in_tree: u64,
    pub pack_count: u64,
    pub standalone_count: u64,
    pub compressed_blobs: u64,
    pub new_blobs_written: u64,
    pub new_bytes_written: u64,
    pub manifest_bytes: u64,
}

/// Whether small files share package-aligned packs or each get a blob of their own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Packing {
    PackSmallFiles,
    OnePerFile,
}

/// Whether blobs are stored zstd-compressed when that saves at least 8%.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    Zstd,
    Off,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IngestOptions {
    pub packing: Packing,
    pub compression: Compression,
}

impl IngestOptions {
    /// Packed and compressed: what the shim and `cloudcache ingest` use.
    pub const DEFAULT: Self = Self {
        packing: Packing::PackSmallFiles,
        compression: Compression::Zstd,
    };
}

pub fn blob_path(store_dir: &Path, hash: &BlobHash) -> PathBuf {
    let hex = hash.to_hex();
    store_dir.join(&hex[0..2]).join(&hex[2..4]).join(&hex)
}

/// A blob's bytes as stored, and how they are encoded.
struct Encoded {
    bytes: Vec<u8>,
    encoding: BlobEncoding,
}

/// Compress `raw` with zstd when enabled and it shrinks the payload by at least 8%.
fn maybe_compress(raw: &[u8], compression: Compression) -> Result<Encoded> {
    let raw_blob = || Encoded {
        bytes: raw.to_vec(),
        encoding: BlobEncoding::Raw,
    };
    if compression == Compression::Off || raw.len() < COMPRESS_MIN_BYTES {
        return Ok(raw_blob());
    }
    let compressed = zstd::bulk::compress(raw, ZSTD_LEVEL)?;
    if compressed.len() * 100 < raw.len() * 92 {
        Ok(Encoded {
            bytes: compressed,
            encoding: BlobEncoding::Zstd,
        })
    } else {
        Ok(raw_blob())
    }
}

/// Derive a deterministic package grouping key from a path relative to the tree root.
/// - pnpm: `.pnpm/<pkg@ver>/...` -> `.pnpm/<pkg@ver>`
/// - scoped npm/bun: `@scope/<pkg>/...` -> `@scope/<pkg>`
/// - unscoped npm/bun: `<pkg>/...` -> `<pkg>`
fn package_group_key(rel: &Path) -> String {
    let mut comps = rel.components().filter_map(|c| c.as_os_str().to_str());
    let Some(first) = comps.next() else {
        return String::new();
    };
    if first == ".pnpm" {
        if let Some(second) = comps.next() {
            return format!(".pnpm/{second}");
        }
        return ".pnpm".to_owned();
    }
    if first.starts_with('@') {
        if let Some(second) = comps.next() {
            return format!("{first}/{second}");
        }
        return first.to_owned();
    }
    first.to_owned()
}

struct PendingSmallFile {
    entry_idx: usize,
    rel_path: PathBuf,
    abs_path: PathBuf,
}

/// A directory from outside the source tree, grafted into the manifest at `at` (relative to the
/// tree's root, e.g. `.cloudcache-workspace/packages/app/node_modules`).
#[derive(Clone, Debug)]
pub struct Graft {
    pub at: PathBuf,
    pub source: PathBuf,
}

/// A directory to walk, and where its contents go in the tree (empty for the root).
struct WalkRoot {
    source: PathBuf,
    at: PathBuf,
}

/// Which kind of blob a newly seen blob is, for the report.
#[derive(Clone, Copy, PartialEq, Eq)]
enum BlobKind {
    Pack,
    Standalone,
}

/// A blob's size before and after encoding.
#[derive(Clone, Copy)]
struct BlobSizes {
    raw: u64,
    stored: u64,
}

/// A file's place in the pack being assembled.
struct PackMember {
    entry_idx: usize,
    offset: u64,
    size: u64,
}

/// A package pack being assembled; identical files within it are stored once.
#[derive(Default)]
struct Pack {
    bytes: Vec<u8>,
    members: Vec<PackMember>,
    offsets: HashMap<BlobHash, u64>,
}

/// A standalone file's blob: its hash and encoding.
struct StoredBlob {
    hash: BlobHash,
    encoding: BlobEncoding,
}

/// A file zstd-compressed into a temporary file, with the hash and size of what was written.
struct CompressedFile {
    hash: BlobHash,
    bytes: u64,
}

fn entry_for(
    id: u64,
    parent_id: u64,
    name: Vec<u8>,
    meta: &fs::Metadata,
    kind: EntryKind,
) -> ManifestEntry {
    ManifestEntry {
        id,
        parent_id,
        name,
        mode: meta.permissions().mode() & 0o7777,
        mtime_secs: meta.mtime().max(0) as u32,
        mtime_nanos: meta.mtime_nsec().max(0) as u32,
        kind,
    }
}

/// Writes a blob to `dest` through a temporary file in the same directory, so readers never see
/// a partial blob.
fn place_blob(dest: &Path, fill: impl FnOnce(&Path) -> std::io::Result<()>) -> Result<()> {
    if let Some(p) = dest.parent() {
        fs::create_dir_all(p)?;
    }
    let tmp = dest.with_extension(format!("tmp.{}", std::process::id()));
    fill(&tmp)?;
    fs::rename(&tmp, dest)?;
    Ok(())
}

pub fn ingest_dir(
    source_dir: &Path,
    blob_store_dir: &Path,
    manifest_out: &Path,
    options: IngestOptions,
) -> Result<IngestReport> {
    ingest_dir_with_grafts(source_dir, &[], blob_store_dir, manifest_out, options)
}

/// Like [`ingest_dir`], with extra directories grafted into the tree. Intermediate directories of
/// each graft point get the root's metadata. Graft points must be relative, must not already exist
/// in the source tree, and must not repeat.
pub fn ingest_dir_with_grafts(
    source_dir: &Path,
    grafts: &[Graft],
    blob_store_dir: &Path,
    manifest_out: &Path,
    options: IngestOptions,
) -> Result<IngestReport> {
    fs::create_dir_all(blob_store_dir)?;
    if let Some(parent) = manifest_out.parent() {
        fs::create_dir_all(parent)?;
    }
    let root_meta = fs::symlink_metadata(source_dir)
        .with_context(|| format!("stat {}", source_dir.display()))?;
    if !root_meta.is_dir() {
        bail!("source is not a directory: {}", source_dir.display());
    }

    let mut ingest = Ingest::new(blob_store_dir, options, source_dir, &root_meta);
    // The source tree first, then each graft, walked with its real root mapped to its graft point.
    let mut roots = vec![WalkRoot {
        source: source_dir.to_path_buf(),
        at: PathBuf::new(),
    }];
    let mut virtual_dirs: HashMap<PathBuf, u64> = HashMap::new();
    for graft in grafts {
        roots.push(ingest.add_graft(source_dir, &root_meta, graft, &mut virtual_dirs)?);
    }
    for root in &roots {
        ingest.walk(root)?;
    }
    ingest.assemble_packs()?;
    ingest.finish(manifest_out)
}

/// The state of one ingest: the entries so far, and the blobs already stored.
struct Ingest<'a> {
    blob_store_dir: &'a Path,
    options: IngestOptions,
    entries: Vec<ManifestEntry>,
    path_to_id: HashMap<PathBuf, u64>,
    root_id: u64,
    next_id: u64,
    report: IngestReport,
    seen_blobs: HashSet<BlobHash>,
    small_groups: BTreeMap<String, Vec<PendingSmallFile>>,
    buf: Vec<u8>,
}

impl<'a> Ingest<'a> {
    fn new(
        blob_store_dir: &'a Path,
        options: IngestOptions,
        source_dir: &Path,
        root_meta: &fs::Metadata,
    ) -> Self {
        let root_id = 1;
        Self {
            blob_store_dir,
            options,
            entries: vec![entry_for(
                root_id,
                root_id,
                Vec::new(),
                root_meta,
                EntryKind::Dir,
            )],
            path_to_id: HashMap::from([(source_dir.to_path_buf(), root_id)]),
            root_id,
            next_id: root_id + 1,
            report: IngestReport {
                dir_count: 1,
                ..IngestReport::default()
            },
            seen_blobs: HashSet::new(),
            small_groups: BTreeMap::new(),
            buf: vec![0u8; 256 * 1024],
        }
    }

    fn allocate_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }

    /// Validates a graft and adds the directories leading to its graft point.
    fn add_graft(
        &mut self,
        source_dir: &Path,
        root_meta: &fs::Metadata,
        graft: &Graft,
        virtual_dirs: &mut HashMap<PathBuf, u64>,
    ) -> Result<WalkRoot> {
        let relative = graft
            .at
            .components()
            .all(|c| matches!(c, std::path::Component::Normal(_)));
        if graft.at.as_os_str().is_empty() || !relative {
            bail!("invalid graft point {}", graft.at.display());
        }
        if fs::symlink_metadata(source_dir.join(&graft.at)).is_ok() {
            bail!(
                "graft point {} already exists in {}",
                graft.at.display(),
                source_dir.display()
            );
        }
        let graft_meta = fs::symlink_metadata(&graft.source)
            .with_context(|| format!("stat {}", graft.source.display()))?;
        if !graft_meta.is_dir() {
            bail!(
                "graft source is not a directory: {}",
                graft.source.display()
            );
        }
        let mut parent_id = self.root_id;
        let mut at = PathBuf::new();
        let components: Vec<_> = graft.at.components().collect();
        for (i, component) in components.iter().enumerate() {
            at.push(component);
            let is_leaf = i + 1 == components.len();
            if let Some(&id) = virtual_dirs.get(&at) {
                if is_leaf {
                    bail!("graft point {} given twice", graft.at.display());
                }
                parent_id = id;
                continue;
            }
            let meta = if is_leaf { &graft_meta } else { root_meta };
            let id = self.allocate_id();
            let name = component.as_os_str().as_encoded_bytes().to_vec();
            self.entries
                .push(entry_for(id, parent_id, name, meta, EntryKind::Dir));
            self.report.dir_count += 1;
            virtual_dirs.insert(at.clone(), id);
            parent_id = id;
        }
        self.path_to_id.insert(graft.source.clone(), parent_id);
        Ok(WalkRoot {
            source: graft.source.clone(),
            at: graft.at.clone(),
        })
    }

    fn walk(&mut self, root: &WalkRoot) -> Result<()> {
        for entry in WalkDir::new(&root.source).follow_links(false).min_depth(1) {
            let entry = entry?;
            let path = entry.path();
            let parent = path.parent().context("entry missing parent")?;
            let parent_id = *self
                .path_to_id
                .get(parent)
                .with_context(|| format!("parent missing for {}", path.display()))?;
            let meta = fs::symlink_metadata(path)?;
            let id = self.allocate_id();
            let Some(kind) = self.entry_kind(root, path, &meta, id)? else {
                continue;
            };
            let name = entry.file_name().as_encoded_bytes().to_vec();
            self.entries
                .push(entry_for(id, parent_id, name, &meta, kind));
        }
        Ok(())
    }

    /// What an entry is; `None` for kinds a tree doesn't hold (sockets, devices).
    fn entry_kind(
        &mut self,
        root: &WalkRoot,
        path: &Path,
        meta: &fs::Metadata,
        id: u64,
    ) -> Result<Option<EntryKind>> {
        let file_type = meta.file_type();
        if file_type.is_dir() {
            self.path_to_id.insert(path.to_path_buf(), id);
            self.report.dir_count += 1;
            return Ok(Some(EntryKind::Dir));
        }
        if file_type.is_symlink() {
            let target = fs::read_link(path)?;
            self.report.symlink_count += 1;
            return Ok(Some(EntryKind::Symlink {
                target: target.into_os_string().into_encoded_bytes(),
            }));
        }
        if !file_type.is_file() {
            return Ok(None);
        }
        let size = meta.len();
        self.report.file_count += 1;
        self.report.logical_bytes += size;
        self.file_kind(root, path, size).map(Some)
    }

    fn file_kind(&mut self, root: &WalkRoot, path: &Path, size: u64) -> Result<EntryKind> {
        let placeholder = EntryKind::File {
            blob_hash: BlobHash::EMPTY,
            encoding: BlobEncoding::Raw,
            blob_offset: 0,
            size,
        };
        if size == 0 {
            return Ok(placeholder);
        }
        if self.options.packing == Packing::PackSmallFiles && size <= PACK_FILE_MAX_BYTES {
            let rel = root.at.join(path.strip_prefix(&root.source)?);
            let pending = PendingSmallFile {
                entry_idx: self.entries.len(),
                rel_path: rel.clone(),
                abs_path: path.to_path_buf(),
            };
            self.small_groups
                .entry(package_group_key(&rel))
                .or_default()
                .push(pending);
            // Patched once its package pack is finalized.
            return Ok(placeholder);
        }
        let stored = self.store_standalone(path, size)?;
        Ok(EntryKind::File {
            blob_hash: stored.hash,
            encoding: stored.encoding,
            blob_offset: 0,
            size,
        })
    }

    /// Records a blob for the report the first time it is seen; returns whether it was new.
    fn first_sighting(
        &mut self,
        hash: BlobHash,
        sizes: BlobSizes,
        kind: BlobKind,
        encoding: BlobEncoding,
    ) -> bool {
        if !self.seen_blobs.insert(hash) {
            return false;
        }
        let r = &mut self.report;
        r.unique_blobs_in_tree += 1;
        r.unique_raw_bytes_in_tree += sizes.raw;
        r.unique_bytes_in_tree += sizes.stored;
        match kind {
            BlobKind::Pack => r.pack_count += 1,
            BlobKind::Standalone => r.standalone_count += 1,
        }
        if encoding == BlobEncoding::Zstd {
            r.compressed_blobs += 1;
        }
        true
    }

    fn written(&mut self, stored: u64) {
        self.report.new_blobs_written += 1;
        self.report.new_bytes_written += stored;
    }

    /// Assembles deterministic package-aligned packs.
    fn assemble_packs(&mut self) -> Result<()> {
        for files in std::mem::take(&mut self.small_groups).into_values() {
            self.pack_group(files)?;
        }
        Ok(())
    }

    fn pack_group(&mut self, mut files: Vec<PendingSmallFile>) -> Result<()> {
        files.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
        let mut pack = Pack::default();
        for f in files {
            let data =
                fs::read(&f.abs_path).with_context(|| format!("read {}", f.abs_path.display()))?;
            if !pack.bytes.is_empty() && pack.bytes.len() + data.len() > PACK_TARGET_BYTES {
                self.flush_pack(&mut pack)?;
            }
            let file_hash = BlobHash(*blake3::hash(&data).as_bytes());
            let offset = match pack.offsets.get(&file_hash) {
                Some(&existing) => existing,
                None => {
                    let off = pack.bytes.len() as u64;
                    pack.bytes.extend_from_slice(&data);
                    pack.offsets.insert(file_hash, off);
                    off
                }
            };
            pack.members.push(PackMember {
                entry_idx: f.entry_idx,
                offset,
                size: data.len() as u64,
            });
        }
        self.flush_pack(&mut pack)
    }

    fn flush_pack(&mut self, pack: &mut Pack) -> Result<()> {
        if pack.members.is_empty() {
            return Ok(());
        }
        let wire = maybe_compress(&pack.bytes, self.options.compression)?;
        let pack_hash = BlobHash(*blake3::hash(&wire.bytes).as_bytes());
        let sizes = BlobSizes {
            raw: pack.bytes.len() as u64,
            stored: wire.bytes.len() as u64,
        };
        if self.first_sighting(pack_hash, sizes, BlobKind::Pack, wire.encoding) {
            let dest = blob_path(self.blob_store_dir, &pack_hash);
            if !dest.exists() {
                place_blob(&dest, |tmp| fs::write(tmp, &wire.bytes))?;
                self.written(sizes.stored);
            }
        }
        for member in pack.members.drain(..) {
            if let Some(entry) = self.entries.get_mut(member.entry_idx) {
                entry.kind = EntryKind::File {
                    blob_hash: pack_hash,
                    encoding: wire.encoding,
                    blob_offset: member.offset,
                    size: member.size,
                };
            }
        }
        pack.bytes.clear();
        pack.offsets.clear();
        Ok(())
    }

    fn store_standalone(&mut self, path: &Path, size: u64) -> Result<StoredBlob> {
        if self.options.compression == Compression::Off || (size as usize) < COMPRESS_MIN_BYTES {
            return self.store_raw_file(path, size);
        }
        // Stream-compress to a temp file while hashing the compressed bytes, so large binaries
        // (e.g. 130 MiB workerd) don't blow memory, and only store zstd if it saves >= 8%.
        let tmp_zst = self.blob_store_dir.join(format!(
            "zst.tmp.{}.{}",
            std::process::id(),
            self.report.file_count
        ));
        let compressed = compress_file(path, &tmp_zst)?;
        if compressed.bytes * 100 >= size * 92 {
            let _ = fs::remove_file(&tmp_zst);
            return self.store_raw_file(path, size);
        }
        let sizes = BlobSizes {
            raw: size,
            stored: compressed.bytes,
        };
        let dest = blob_path(self.blob_store_dir, &compressed.hash);
        if self.first_sighting(
            compressed.hash,
            sizes,
            BlobKind::Standalone,
            BlobEncoding::Zstd,
        ) && !dest.exists()
        {
            if let Some(p) = dest.parent() {
                fs::create_dir_all(p)?;
            }
            fs::rename(&tmp_zst, &dest)?;
            self.written(compressed.bytes);
        } else {
            let _ = fs::remove_file(&tmp_zst);
        }
        Ok(StoredBlob {
            hash: compressed.hash,
            encoding: BlobEncoding::Zstd,
        })
    }

    fn store_raw_file(&mut self, path: &Path, size: u64) -> Result<StoredBlob> {
        let hash = hash_file(path, &mut self.buf)?;
        let sizes = BlobSizes {
            raw: size,
            stored: size,
        };
        if self.first_sighting(hash, sizes, BlobKind::Standalone, BlobEncoding::Raw) {
            let dest = blob_path(self.blob_store_dir, &hash);
            if !dest.exists() {
                place_blob(&dest, |tmp| fs::copy(path, tmp).map(|_| ()))?;
                self.written(size);
            }
        }
        Ok(StoredBlob {
            hash,
            encoding: BlobEncoding::Raw,
        })
    }

    fn finish(self, manifest_out: &Path) -> Result<IngestReport> {
        let manifest = Manifest {
            entries: self.entries,
        };
        manifest.write_to_file(manifest_out)?;
        let mut report = self.report;
        report.manifest_bytes = fs::metadata(manifest_out)?.len();
        Ok(report)
    }
}

/// Writes `src` zstd-compressed to `dest`, hashing the compressed bytes as they are written.
fn compress_file(src: &Path, dest: &Path) -> Result<CompressedFile> {
    struct HashingWriter<W: Write> {
        inner: W,
        hasher: blake3::Hasher,
        written: u64,
    }
    impl<W: Write> Write for HashingWriter<W> {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            let n = self.inner.write(buf)?;
            self.hasher.update(&buf[..n]);
            self.written += n as u64;
            Ok(n)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            self.inner.flush()
        }
    }
    let mut reader =
        BufReader::new(File::open(src).with_context(|| format!("open {}", src.display()))?);
    let writer = HashingWriter {
        inner: BufWriter::new(File::create(dest)?),
        hasher: blake3::Hasher::new(),
        written: 0,
    };
    let mut enc = zstd::Encoder::new(writer, ZSTD_LEVEL)?;
    std::io::copy(&mut reader, &mut enc)?;
    let mut writer = enc.finish()?;
    writer.flush()?;
    Ok(CompressedFile {
        hash: BlobHash(*writer.hasher.finalize().as_bytes()),
        bytes: writer.written,
    })
}

fn hash_file(path: &Path, buf: &mut [u8]) -> Result<BlobHash> {
    let mut file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut hasher = blake3::Hasher::new();
    loop {
        let n = file.read(buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(BlobHash(*hasher.finalize().as_bytes()))
}

impl Manifest {
    pub fn empty_root() -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        Self {
            entries: vec![ManifestEntry {
                id: 1,
                parent_id: 1,
                name: Vec::new(),
                mode: 0o755,
                mtime_secs: now.as_secs() as u32,
                mtime_nanos: now.subsec_nanos(),
                kind: EntryKind::Dir,
            }],
        }
    }

    pub fn write_to_file(&self, path: &Path) -> Result<()> {
        let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
        let file = File::create(&tmp)?;
        let mut enc = zstd::Encoder::new(BufWriter::new(file), ZSTD_LEVEL)?;
        self.write_raw(&mut enc)?;
        let mut inner = enc.finish()?;
        inner.flush()?;
        drop(inner);
        fs::rename(&tmp, path)?;
        Ok(())
    }

    fn write_raw(&self, w: &mut impl Write) -> Result<()> {
        w.write_all(MAGIC)?;
        w.write_all(&(self.entries.len() as u64).to_le_bytes())?;
        for e in &self.entries {
            w.write_all(&e.id.to_le_bytes())?;
            w.write_all(&e.parent_id.to_le_bytes())?;
            w.write_all(&e.mode.to_le_bytes())?;
            w.write_all(&e.mtime_secs.to_le_bytes())?;
            w.write_all(&e.mtime_nanos.to_le_bytes())?;
            w.write_all(&(e.name.len() as u32).to_le_bytes())?;
            w.write_all(&e.name)?;
            match &e.kind {
                EntryKind::Dir => {
                    w.write_all(&[0u8])?;
                }
                EntryKind::File {
                    blob_hash,
                    encoding,
                    blob_offset,
                    size,
                } => {
                    w.write_all(&[1u8])?;
                    w.write_all(&blob_hash.0)?;
                    w.write_all(&[*encoding as u8])?;
                    w.write_all(&blob_offset.to_le_bytes())?;
                    w.write_all(&size.to_le_bytes())?;
                }
                EntryKind::Symlink { target } => {
                    w.write_all(&[2u8])?;
                    w.write_all(&(target.len() as u32).to_le_bytes())?;
                    w.write_all(target)?;
                }
            }
        }
        Ok(())
    }

    pub fn read_from_file(path: &Path) -> Result<Self> {
        let bytes = fs::read(path).with_context(|| format!("open manifest {}", path.display()))?;
        Self::from_bytes(&bytes)
    }

    /// Decodes a manifest as stored on disk or served by the remote (raw or zstd-compressed).
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.starts_with(&ZSTD_MAGIC) {
            let mut dec = zstd::Decoder::new(bytes)?;
            Self::read_raw(&mut dec)
        } else {
            Self::read_raw(&mut &bytes[..])
        }
    }

    fn read_raw(r: &mut impl Read) -> Result<Self> {
        let mut magic = [0u8; 8];
        r.read_exact(&mut magic)?;
        if &magic != MAGIC {
            bail!("bad manifest magic (expected CCFS0003)");
        }
        let count = read_u64(r)? as usize;
        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            let id = read_u64(r)?;
            let parent_id = read_u64(r)?;
            let mode = read_u32(r)?;
            let mtime_secs = read_u32(r)?;
            let mtime_nanos = read_u32(r)?;
            let name_len = read_u32(r)? as usize;
            let mut name = vec![0u8; name_len];
            r.read_exact(&mut name)?;
            let mut tag = [0u8; 1];
            r.read_exact(&mut tag)?;
            let kind = match tag[0] {
                0 => EntryKind::Dir,
                1 => {
                    let mut hash = [0u8; 32];
                    r.read_exact(&mut hash)?;
                    let mut enc_byte = [0u8; 1];
                    r.read_exact(&mut enc_byte)?;
                    let encoding = BlobEncoding::from_u8(enc_byte[0])?;
                    let blob_offset = read_u64(r)?;
                    let size = read_u64(r)?;
                    EntryKind::File {
                        blob_hash: BlobHash(hash),
                        encoding,
                        blob_offset,
                        size,
                    }
                }
                2 => {
                    let len = read_u32(r)? as usize;
                    let mut target = vec![0u8; len];
                    r.read_exact(&mut target)?;
                    EntryKind::Symlink { target }
                }
                other => bail!("unknown entry tag {other}"),
            };
            entries.push(ManifestEntry {
                id,
                parent_id,
                name,
                mode,
                mtime_secs,
                mtime_nanos,
                kind,
            });
        }
        Ok(Self { entries })
    }
}

fn read_u64(r: &mut impl Read) -> Result<u64> {
    let mut b = [0u8; 8];
    r.read_exact(&mut b)?;
    Ok(u64::from_le_bytes(b))
}

fn read_u32(r: &mut impl Read) -> Result<u32> {
    let mut b = [0u8; 4];
    r.read_exact(&mut b)?;
    Ok(u32::from_le_bytes(b))
}
