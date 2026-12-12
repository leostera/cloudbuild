use thiserror::Error;

pub const FRAME_VERSION: u8 = 1;
pub const FRAME_HEADER_LEN: usize = 6;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameKind {
    BlobChunk = 1,
    ArtifactChunk = 2,
    StdinChunk = 3,
}

impl FrameKind {
    pub fn from_byte(b: u8) -> Result<Self, FrameError> {
        match b {
            1 => Ok(Self::BlobChunk),
            2 => Ok(Self::ArtifactChunk),
            3 => Ok(Self::StdinChunk),
            other => Err(FrameError::UnknownKind(other)),
        }
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum FrameError {
    #[error("binary frame too short: expected at least {FRAME_HEADER_LEN} bytes, got {0}")]
    TooShort(usize),
    #[error("unsupported binary frame version {0}")]
    UnsupportedVersion(u8),
    #[error("unknown binary frame kind {0}")]
    UnknownKind(u8),
}

/// Binary WebSocket frame carrying a raw byte chunk for a JSON-RPC stream.
///
/// Layout: `[version: u8 = 1][kind: u8][stream_id: u32 big-endian][payload...]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinaryFrame {
    pub kind: FrameKind,
    pub stream_id: u32,
    pub payload: Vec<u8>,
}

impl BinaryFrame {
    pub fn new(kind: FrameKind, stream_id: u32, payload: Vec<u8>) -> Self {
        Self {
            kind,
            stream_id,
            payload,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(FRAME_HEADER_LEN + self.payload.len());
        buf.push(FRAME_VERSION);
        buf.push(self.kind as u8);
        buf.extend_from_slice(&self.stream_id.to_be_bytes());
        buf.extend_from_slice(&self.payload);
        buf
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, FrameError> {
        if bytes.len() < FRAME_HEADER_LEN {
            return Err(FrameError::TooShort(bytes.len()));
        }
        if bytes[0] != FRAME_VERSION {
            return Err(FrameError::UnsupportedVersion(bytes[0]));
        }
        let kind = FrameKind::from_byte(bytes[1])?;
        let stream_id = u32::from_be_bytes([bytes[2], bytes[3], bytes[4], bytes[5]]);
        let payload = bytes[FRAME_HEADER_LEN..].to_vec();
        Ok(Self {
            kind,
            stream_id,
            payload,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrips_binary_frames() {
        for kind in [
            FrameKind::BlobChunk,
            FrameKind::ArtifactChunk,
            FrameKind::StdinChunk,
        ] {
            let frame = BinaryFrame::new(kind, 42, b"raw-bytes-0123".to_vec());
            let encoded = frame.encode();
            let decoded = BinaryFrame::decode(&encoded).unwrap();
            assert_eq!(frame, decoded);
        }
    }

    #[test]
    fn rejects_invalid_frames() {
        assert_eq!(
            BinaryFrame::decode(&[1, 1, 0]),
            Err(FrameError::TooShort(3))
        );
        assert_eq!(
            BinaryFrame::decode(&[2, 1, 0, 0, 0, 1]),
            Err(FrameError::UnsupportedVersion(2))
        );
        assert_eq!(
            BinaryFrame::decode(&[1, 99, 0, 0, 0, 1]),
            Err(FrameError::UnknownKind(99))
        );
    }
}
