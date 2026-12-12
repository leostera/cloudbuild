use std::fmt;
use std::path::{Component, Path, PathBuf};

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ValidationError {
    #[error("workspace id {0:?} must match [a-z0-9][a-z0-9_-]{{0,63}}")]
    InvalidWorkspaceId(String),
    #[error("host name {0:?} must match [a-z0-9][a-z0-9._-]{{0,63}}")]
    InvalidHostName(String),
    #[error("content hash must be 64 lowercase hex characters, got {0:?}")]
    InvalidContentHash(String),
    #[error("relative path {0:?} is invalid: {1}")]
    InvalidRelPath(String, &'static str),
    #[error("node id {0:?} must match [a-z0-9][a-z0-9._-]{{0,63}}")]
    InvalidNodeId(String),
    #[error("capability tag {0:?} must match [a-z0-9][a-z0-9._:/-]{{0,63}}")]
    InvalidCapabilityTag(String),
    #[error("unsupported os {0:?}; expected linux, macos, or windows")]
    InvalidOsKind(String),
    #[error("unsupported arch {0:?}; expected x86_64 or aarch64")]
    InvalidArchKind(String),
}

/// Validated identifier for a remote workspace (`[a-z0-9][a-z0-9_-]{0,63}`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct WorkspaceId(String);

impl WorkspaceId {
    pub fn parse(raw: impl AsRef<str>) -> Result<Self, ValidationError> {
        let s = raw.as_ref();
        if s.is_empty() || s.len() > 64 {
            return Err(ValidationError::InvalidWorkspaceId(s.to_owned()));
        }
        let mut bytes = s.bytes();
        let Some(first) = bytes.next() else {
            return Err(ValidationError::InvalidWorkspaceId(s.to_owned()));
        };
        if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
            return Err(ValidationError::InvalidWorkspaceId(s.to_owned()));
        }
        if !bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_') {
            return Err(ValidationError::InvalidWorkspaceId(s.to_owned()));
        }
        Ok(Self(s.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for WorkspaceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for WorkspaceId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(raw).map_err(serde::de::Error::custom)
    }
}

/// Validated name for a configured build host (`[a-z0-9][a-z0-9._-]{0,63}`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct HostName(String);

impl HostName {
    pub fn parse(raw: impl AsRef<str>) -> Result<Self, ValidationError> {
        let s = raw.as_ref();
        if s.is_empty() || s.len() > 64 {
            return Err(ValidationError::InvalidHostName(s.to_owned()));
        }
        let mut bytes = s.bytes();
        let Some(first) = bytes.next() else {
            return Err(ValidationError::InvalidHostName(s.to_owned()));
        };
        if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
            return Err(ValidationError::InvalidHostName(s.to_owned()));
        }
        if !bytes.all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_' || b == b'.'
        }) {
            return Err(ValidationError::InvalidHostName(s.to_owned()));
        }
        Ok(Self(s.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for HostName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for HostName {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(raw).map_err(serde::de::Error::custom)
    }
}

/// Validated BLAKE3-256 content hash stored as raw 32 bytes and serialized as lowercase hex.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ContentHash([u8; 32]);

impl ContentHash {
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub fn from_hex(raw: &str) -> Result<Self, ValidationError> {
        if raw.len() != 64 {
            return Err(ValidationError::InvalidContentHash(raw.to_owned()));
        }
        let mut out = [0u8; 32];
        let bytes = raw.as_bytes();
        for (i, slot) in out.iter_mut().enumerate() {
            let hi = hex_nibble(bytes[i * 2])
                .ok_or_else(|| ValidationError::InvalidContentHash(raw.to_owned()))?;
            let lo = hex_nibble(bytes[i * 2 + 1])
                .ok_or_else(|| ValidationError::InvalidContentHash(raw.to_owned()))?;
            *slot = (hi << 4) | lo;
        }
        Ok(Self(out))
    }

    pub fn to_hex(&self) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut s = String::with_capacity(64);
        for &b in &self.0 {
            s.push(HEX[(b >> 4) as usize] as char);
            s.push(HEX[(b & 0x0f) as usize] as char);
        }
        s
    }

    /// Two-character hex shard prefix for content-addressed directory storage.
    pub fn prefix_hex(&self) -> String {
        format!("{:02x}", self.0[0])
    }
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    }
}

impl fmt::Debug for ContentHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ContentHash").field(&self.to_hex()).finish()
    }
}

impl fmt::Display for ContentHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl Serialize for ContentHash {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_hex())
    }
}

impl<'de> Deserialize<'de> for ContentHash {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::from_hex(&raw).map_err(serde::de::Error::custom)
    }
}

/// Validated workspace-relative POSIX path.
///
/// Invariants enforced on construction:
/// - Non-empty, no NUL bytes, no Windows backslashes.
/// - No leading or trailing `/`, no empty segments (`//`), no `.` or `..` segments.
/// - Never starts with `.git`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct RelPath(String);

impl RelPath {
    pub fn parse(raw: impl AsRef<str>) -> Result<Self, ValidationError> {
        let s = raw.as_ref();
        if s.is_empty() {
            return Err(ValidationError::InvalidRelPath(s.to_owned(), "empty path"));
        }
        if s.contains('\0') {
            return Err(ValidationError::InvalidRelPath(
                s.to_owned(),
                "contains NUL",
            ));
        }
        if s.contains('\\') {
            return Err(ValidationError::InvalidRelPath(
                s.to_owned(),
                "contains backslash",
            ));
        }
        if s.starts_with('/') || s.ends_with('/') {
            return Err(ValidationError::InvalidRelPath(
                s.to_owned(),
                "leading or trailing slash",
            ));
        }
        for (idx, seg) in s.split('/').enumerate() {
            if seg.is_empty() {
                return Err(ValidationError::InvalidRelPath(
                    s.to_owned(),
                    "empty path segment",
                ));
            }
            if seg == "." || seg == ".." {
                return Err(ValidationError::InvalidRelPath(
                    s.to_owned(),
                    "dot or parent traversal segment",
                ));
            }
            if idx == 0 && seg == ".git" {
                return Err(ValidationError::InvalidRelPath(
                    s.to_owned(),
                    ".git is not syncable",
                ));
            }
            if seg.contains(':')
                && idx == 0
                && seg.len() == 2
                && seg.as_bytes()[0].is_ascii_alphabetic()
            {
                return Err(ValidationError::InvalidRelPath(
                    s.to_owned(),
                    "drive prefix is not relative",
                ));
            }
        }
        Ok(Self(s.to_owned()))
    }

    pub fn from_os_relative(path: &Path) -> Result<Self, ValidationError> {
        let mut parts = Vec::new();
        for comp in path.components() {
            match comp {
                Component::Normal(seg) => {
                    let s = seg.to_str().ok_or_else(|| {
                        ValidationError::InvalidRelPath(
                            path.display().to_string(),
                            "non-UTF-8 path",
                        )
                    })?;
                    parts.push(s);
                }
                _ => {
                    return Err(ValidationError::InvalidRelPath(
                        path.display().to_string(),
                        "non-normal path component",
                    ));
                }
            }
        }
        Self::parse(parts.join("/"))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn join_under(&self, root: &Path) -> PathBuf {
        let mut out = root.to_path_buf();
        for seg in self.0.split('/') {
            out.push(seg);
        }
        out
    }
}

impl fmt::Display for RelPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for RelPath {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(raw).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ManifestEntryKind {
    File {
        hash: ContentHash,
        len: u64,
        mode: u32,
    },
    Symlink {
        target: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestEntry {
    pub path: RelPath,
    #[serde(flatten)]
    pub kind: ManifestEntryKind,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub entries: Vec<ManifestEntry>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workspace_id_accepts_valid_and_rejects_traversal() {
        assert!(WorkspaceId::parse("cargo-cloud_1a2b").is_ok());
        assert!(WorkspaceId::parse("").is_err());
        assert!(WorkspaceId::parse("../escape").is_err());
        assert!(WorkspaceId::parse("UpperCase").is_err());
        assert!(WorkspaceId::parse("-leading-dash").is_err());
    }

    #[test]
    fn rel_path_rejects_escapes_and_git() {
        assert!(RelPath::parse("src/main.rs").is_ok());
        assert!(RelPath::parse("Cargo.toml").is_ok());
        assert!(RelPath::parse("../secret").is_err());
        assert!(RelPath::parse("/etc/passwd").is_err());
        assert!(RelPath::parse("a//b").is_err());
        assert!(RelPath::parse(".git/config").is_err());
        assert!(RelPath::parse("a\\b").is_err());
        assert!(RelPath::parse("C:/windows").is_err());
    }

    #[test]
    fn content_hash_roundtrips_json() {
        let h = ContentHash::from_bytes([0xab; 32]);
        let json = serde_json::to_string(&h).unwrap();
        let parsed: ContentHash = serde_json::from_str(&json).unwrap();
        assert_eq!(h, parsed);
        assert_eq!(h.prefix_hex(), "ab");
        assert!(ContentHash::from_hex("ZZZZ").is_err());
    }
}
