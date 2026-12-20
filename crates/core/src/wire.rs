use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileEntry {
    pub path: String,
    pub size: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct Offer {
    pub files: Vec<FileEntry>,
    pub empty_dirs: Vec<String>,
    pub skipped: Vec<String>,
}

impl Offer {
    pub fn total_size(&self) -> u64 {
        self.files.iter().map(|f| f.size).sum()
    }
}

/// `sources[i]` is the on-disk file for `offer.files[i]`.
#[derive(Debug, Clone)]
pub struct Outgoing {
    pub sources: Vec<PathBuf>,
    pub offer: Offer,
}

use crate::net::{PeerAddr, PeerId, RecvStream, SendStream};

pub const PROTOCOL_VERSION: u32 = 1;

/// Largest framed message accepted or produced.
pub const MAX_MSG: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireError {
    Version(u32),
    TooBig,
    Decode(String),
    Io(String),
}

impl std::fmt::Display for WireError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WireError::Version(v) => write!(f, "unsupported protocol version {v}"),
            WireError::TooBig => write!(f, "message too big"),
            WireError::Decode(e) => write!(f, "decode error: {e}"),
            WireError::Io(e) => write!(f, "io error: {e}"),
        }
    }
}

impl std::error::Error for WireError {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SenderHello {
    pub addr: PeerAddr,
    pub device_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReceiverHello {
    pub id: PeerId,
}

/// 4-byte big-endian protocol version followed by postcard bytes.
pub fn encode_hello<T: Serialize>(v: &T) -> Vec<u8> {
    let mut out = PROTOCOL_VERSION.to_be_bytes().to_vec();
    out.extend(postcard::to_stdvec(v).expect("hello serialises"));
    out
}

pub fn decode_hello<T: for<'a> Deserialize<'a>>(b: &[u8]) -> Result<T, WireError> {
    if b.len() < 4 {
        return Err(WireError::Decode("hello too short".into()));
    }
    let ver = u32::from_be_bytes([b[0], b[1], b[2], b[3]]);
    if ver != PROTOCOL_VERSION {
        return Err(WireError::Version(ver));
    }
    postcard::from_bytes(&b[4..]).map_err(|e| WireError::Decode(e.to_string()))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Control {
    Ready,
    Offer(Offer),
    Accept,
    Decline,
    Request { file: u32, offset: u64 },
    FileDone { file: u32, hash: [u8; 32] },
    FileFailed { file: u32, reason: String },
    Cancel,
}

/// Precedes each data chunk stream: 12 bytes, big-endian.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DataHeader {
    pub file: u32,
    pub offset: u64,
}

impl DataHeader {
    pub fn to_bytes(&self) -> [u8; 12] {
        let mut b = [0u8; 12];
        b[..4].copy_from_slice(&self.file.to_be_bytes());
        b[4..].copy_from_slice(&self.offset.to_be_bytes());
        b
    }

    pub fn from_bytes(b: &[u8; 12]) -> Self {
        DataHeader {
            file: u32::from_be_bytes(b[..4].try_into().unwrap()),
            offset: u64::from_be_bytes(b[4..].try_into().unwrap()),
        }
    }
}

/// Frame: u32 big-endian length + postcard bytes.
pub async fn write_msg<T: Serialize>(s: &mut SendStream, msg: &T) -> Result<(), WireError> {
    let body = postcard::to_stdvec(msg).map_err(|e| WireError::Decode(e.to_string()))?;
    if body.len() > MAX_MSG {
        return Err(WireError::TooBig);
    }
    s.write_all(&(body.len() as u32).to_be_bytes())
        .await
        .map_err(|e| WireError::Io(e.to_string()))?;
    s.write_all(&body)
        .await
        .map_err(|e| WireError::Io(e.to_string()))
}

pub async fn read_msg<T: for<'a> Deserialize<'a>>(r: &mut RecvStream) -> Result<T, WireError> {
    let mut len = [0u8; 4];
    r.read_exact(&mut len)
        .await
        .map_err(|e| WireError::Io(e.to_string()))?;
    read_body(r, len, &mut || {}).await
}

/// Like [`read_msg`], but a stream the peer finished cleanly before the next
/// message gives `Ok(None)`.
pub async fn read_msg_opt<T: for<'a> Deserialize<'a>>(
    r: &mut RecvStream,
) -> Result<Option<T>, WireError> {
    read_msg_with(r, || {}).await
}

/// Like [`read_msg_opt`]; calls `arrived` whenever some bytes have come in.
pub async fn read_msg_with<T: for<'a> Deserialize<'a>>(
    r: &mut RecvStream,
    mut arrived: impl FnMut(),
) -> Result<Option<T>, WireError> {
    let mut len = [0u8; 4];
    let mut got = 0;
    while got < len.len() {
        match r
            .read(&mut len[got..])
            .await
            .map_err(|e| WireError::Io(e.to_string()))?
        {
            Some(n) => {
                got += n;
                arrived();
            }
            None if got == 0 => return Ok(None),
            None => return Err(WireError::Decode("stream ended inside a message".into())),
        }
    }
    read_body(r, len, &mut arrived).await.map(Some)
}

async fn read_body<T: for<'a> Deserialize<'a>>(
    r: &mut RecvStream,
    len: [u8; 4],
    arrived: &mut impl FnMut(),
) -> Result<T, WireError> {
    let len = u32::from_be_bytes(len) as usize;
    if len > MAX_MSG {
        return Err(WireError::TooBig);
    }
    let mut buf = vec![0u8; len];
    let mut got = 0;
    while got < len {
        match r.read(&mut buf[got..]).await.map_err(|e| WireError::Io(e.to_string()))? {
            Some(n) => {
                got += n;
                arrived();
            }
            None => return Err(WireError::Io("stream ended inside a message".into())),
        }
    }
    postcard::from_bytes(&buf).map_err(|e| WireError::Decode(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_peer_id() -> PeerId {
        crate::net::random_peer_id()
    }

    #[test]
    fn hello_version_checked() {
        let mut b = encode_hello(&ReceiverHello { id: test_peer_id() });
        b[3] = 2;
        assert!(matches!(
            decode_hello::<ReceiverHello>(&b),
            Err(WireError::Version(2))
        ));
    }

    #[test]
    fn hello_roundtrip() {
        let h = ReceiverHello { id: test_peer_id() };
        assert_eq!(decode_hello::<ReceiverHello>(&encode_hello(&h)).unwrap(), h);
    }

    #[test]
    fn big_offsets_and_empty_files_roundtrip() {
        let c = Control::Request { file: 7, offset: 5_000_000_000 };
        assert_eq!(
            postcard::from_bytes::<Control>(&postcard::to_stdvec(&c).unwrap()).unwrap(),
            c
        );
        let o = Offer {
            files: vec![FileEntry { path: "e".into(), size: 0 }],
            empty_dirs: vec![],
            skipped: vec![],
        };
        assert_eq!(o.total_size(), 0);
        let h = DataHeader { file: 1, offset: 5_000_000_000 };
        assert_eq!(DataHeader::from_bytes(&h.to_bytes()), h);
    }
}
