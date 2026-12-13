//! Pure, I/O-free concurrency core for CloudCache.
//!
//! Kept free of `tokio::net`/`tokio::fs` so `RUSTFLAGS="--cfg loom" cargo test -p cloudcache-core`
//! instruments BOTH this crate's primitives AND `tokio::sync` internals under Loom's deterministic
//! thread/future scheduler.

pub mod lru;
pub mod singleflight;
pub mod sync;

#[cfg(all(test, loom))]
mod loom_tests;

use std::fmt::Write as _;

/// A string that is not a BLAKE3 hash in hex.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InvalidBlobHash {
    /// Not 64 characters long.
    Length(usize),
    /// Contains a character that is not a hex digit.
    NotHex(String),
}

impl std::fmt::Display for InvalidBlobHash {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Length(len) => write!(f, "invalid blob hash length: {len}"),
            Self::NotHex(s) => write!(f, "invalid hex in hash {s}"),
        }
    }
}

impl std::error::Error for InvalidBlobHash {}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlobHash(pub [u8; 32]);

impl BlobHash {
    pub const EMPTY: Self = Self([0u8; 32]);

    pub fn to_hex(self) -> String {
        let mut s = String::with_capacity(64);
        for b in self.0 {
            let _ = write!(&mut s, "{b:02x}");
        }
        s
    }

    pub fn from_hex(s: &str) -> Result<Self, InvalidBlobHash> {
        if s.len() != 64 {
            return Err(InvalidBlobHash::Length(s.len()));
        }
        let mut out = [0u8; 32];
        for (i, byte) in out.iter_mut().enumerate() {
            let digits = s.get(i * 2..i * 2 + 2);
            *byte = digits
                .and_then(|d| u8::from_str_radix(d, 16).ok())
                .ok_or_else(|| InvalidBlobHash::NotHex(s.to_owned()))?;
        }
        Ok(Self(out))
    }
}

impl std::fmt::Debug for BlobHash {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "BlobHash({})", &self.to_hex()[..12])
    }
}
