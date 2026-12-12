use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use cargo_cloud_protocol::ContentHash;
use thiserror::Error;

static TMP_COUNTER: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Error)]
pub enum CasError {
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("hash mismatch: expected {expected}, computed {actual}")]
    HashMismatch {
        expected: ContentHash,
        actual: ContentHash,
    },
    #[error("length mismatch: expected {expected} bytes, received {actual} bytes")]
    LengthMismatch { expected: u64, actual: u64 },
    #[error("blob not found in CAS: {0}")]
    MissingBlob(ContentHash),
}

/// Content-addressed immutable blob store backed by `<root>/blobs/<prefix>/<hash>`.
#[derive(Debug, Clone)]
pub struct CasStore {
    root: PathBuf,
}

impl CasStore {
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, CasError> {
        let root = root.into();
        fs::create_dir_all(root.join("blobs"))?;
        fs::create_dir_all(root.join("tmp"))?;
        Ok(Self { root })
    }

    pub fn blob_path(&self, hash: ContentHash) -> PathBuf {
        self.root
            .join("blobs")
            .join(hash.prefix_hex())
            .join(hash.to_hex())
    }

    pub fn contains(&self, hash: ContentHash) -> bool {
        self.blob_path(hash).is_file()
    }

    pub fn begin_write(
        &self,
        expected_hash: ContentHash,
        expected_len: u64,
    ) -> Result<BlobWriter, CasError> {
        let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp_path = self
            .root
            .join("tmp")
            .join(format!("blob-{}-{seq}.part", std::process::id()));
        let file = File::create(&tmp_path)?;
        Ok(BlobWriter {
            store: self.clone(),
            tmp_path,
            file: Some(file),
            hasher: blake3::Hasher::new(),
            written: 0,
            expected_hash,
            expected_len,
        })
    }

    pub fn put_bytes(&self, expected_hash: ContentHash, bytes: &[u8]) -> Result<(), CasError> {
        let mut writer = self.begin_write(expected_hash, bytes.len() as u64)?;
        writer.write_chunk(bytes)?;
        writer.finish()
    }

    pub fn copy_to(&self, hash: ContentHash, dest: &Path) -> Result<(), CasError> {
        let src = self.blob_path(hash);
        if !src.is_file() {
            return Err(CasError::MissingBlob(hash));
        }
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::copy(&src, dest)?;
        Ok(())
    }
}

/// Streaming, integrity-checked writer for a single CAS blob.
///
/// Removes its temporary file on drop if not cleanly committed.
pub struct BlobWriter {
    store: CasStore,
    tmp_path: PathBuf,
    file: Option<File>,
    hasher: blake3::Hasher,
    written: u64,
    expected_hash: ContentHash,
    expected_len: u64,
}

impl BlobWriter {
    pub fn write_chunk(&mut self, chunk: &[u8]) -> Result<(), CasError> {
        let next = self.written.saturating_add(chunk.len() as u64);
        if next > self.expected_len {
            return Err(CasError::LengthMismatch {
                expected: self.expected_len,
                actual: next,
            });
        }
        if let Some(file) = self.file.as_mut() {
            file.write_all(chunk)?;
        }
        self.hasher.update(chunk);
        self.written = next;
        Ok(())
    }

    pub fn written(&self) -> u64 {
        self.written
    }

    pub fn expected_len(&self) -> u64 {
        self.expected_len
    }

    pub fn finish(mut self) -> Result<(), CasError> {
        if self.written != self.expected_len {
            return Err(CasError::LengthMismatch {
                expected: self.expected_len,
                actual: self.written,
            });
        }
        if let Some(mut file) = self.file.take() {
            file.flush()?;
        }
        let actual = ContentHash::from_bytes(*self.hasher.finalize().as_bytes());
        if actual != self.expected_hash {
            let _ = fs::remove_file(&self.tmp_path);
            return Err(CasError::HashMismatch {
                expected: self.expected_hash,
                actual,
            });
        }
        let final_path = self.store.blob_path(self.expected_hash);
        if let Some(parent) = final_path.parent() {
            fs::create_dir_all(parent)?;
        }
        if final_path.is_file() {
            let _ = fs::remove_file(&self.tmp_path);
        } else {
            fs::rename(&self.tmp_path, &final_path)?;
        }
        Ok(())
    }
}

impl Drop for BlobWriter {
    fn drop(&mut self) {
        self.file.take();
        if self.tmp_path.exists() {
            let _ = fs::remove_file(&self.tmp_path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verifies_hash_and_rejects_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let cas = CasStore::open(dir.path()).unwrap();
        let data = b"fn main() { println!(\"hi\"); }\n";
        let good = ContentHash::from_bytes(*blake3::hash(data).as_bytes());
        let bad = ContentHash::from_bytes([0u8; 32]);

        assert!(matches!(
            cas.put_bytes(bad, data),
            Err(CasError::HashMismatch { .. })
        ));
        assert!(!cas.contains(bad));

        cas.put_bytes(good, data).unwrap();
        assert!(cas.contains(good));
    }
}
