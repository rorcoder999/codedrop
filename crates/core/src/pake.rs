//! SPAKE2 handshake and sealed channel.
//!
//! Both devices run SPAKE2 (symmetric, identity `codedrop-v1`) with the code's
//! digits as the password. The shared key is split with HKDF-SHA256 into two
//! key-confirmation values and two directional ChaCha20-Poly1305 keys.

use std::fmt;

use chacha20poly1305::aead::{Aead, KeyInit};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};
use hkdf::Hkdf;
use sha2::Sha256;
use spake2::{Ed25519Group, Identity, Password, Spake2};
use subtle::ConstantTimeEq;

use crate::code::Code;

const IDENTITY: &[u8] = b"codedrop-v1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    Sender,
    Receiver,
}

#[derive(Debug, PartialEq, Eq)]
pub enum PakeError {
    WrongCode,
    BadMessage,
    Decrypt,
}

impl fmt::Display for PakeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            PakeError::WrongCode => "wrong code",
            PakeError::BadMessage => "malformed handshake message",
            PakeError::Decrypt => "could not decrypt message",
        })
    }
}

impl std::error::Error for PakeError {}

pub struct Handshake {
    state: Spake2<Ed25519Group>,
    side: Side,
}

impl Handshake {
    /// Returns the handshake state and the message to send to the peer.
    pub fn start(code: &Code, side: Side) -> (Handshake, Vec<u8>) {
        let (state, msg) = Spake2::<Ed25519Group>::start_symmetric(
            &Password::new(code.digits().as_bytes()),
            &Identity::new(IDENTITY),
        );
        (Handshake { state, side }, msg)
    }

    pub fn finish(self, peer_msg: &[u8]) -> Result<Pending, PakeError> {
        let key = self
            .state
            .finish(peer_msg)
            .map_err(|_| PakeError::BadMessage)?;
        let hk = Hkdf::<Sha256>::new(None, &key);
        let derive = |info: &str| -> [u8; 32] {
            let mut out = [0u8; 32];
            hk.expand(info.as_bytes(), &mut out)
                .expect("32 bytes is a valid HKDF output length");
            out
        };
        let (mine, theirs, send, recv) = match self.side {
            Side::Sender => (
                "codedrop-v1 confirm sender",
                "codedrop-v1 confirm receiver",
                "codedrop-v1 key sender->receiver",
                "codedrop-v1 key receiver->sender",
            ),
            Side::Receiver => (
                "codedrop-v1 confirm receiver",
                "codedrop-v1 confirm sender",
                "codedrop-v1 key receiver->sender",
                "codedrop-v1 key sender->receiver",
            ),
        };
        Ok(Pending {
            my_confirm: derive(mine),
            peer_confirm: derive(theirs),
            send_key: derive(send),
            recv_key: derive(recv),
        })
    }
}

pub struct Pending {
    my_confirm: [u8; 32],
    peer_confirm: [u8; 32],
    send_key: [u8; 32],
    recv_key: [u8; 32],
}

impl Pending {
    pub fn my_confirm(&self) -> [u8; 32] {
        self.my_confirm
    }

    /// Constant-time check of the peer's confirmation value.
    pub fn verify(self, peer_confirm: &[u8]) -> Result<Channel, PakeError> {
        if peer_confirm.len() != 32 {
            return Err(PakeError::BadMessage);
        }
        if !bool::from(self.peer_confirm.ct_eq(peer_confirm)) {
            return Err(PakeError::WrongCode);
        }
        Ok(Channel {
            send: ChaCha20Poly1305::new(Key::from_slice(&self.send_key)),
            recv: ChaCha20Poly1305::new(Key::from_slice(&self.recv_key)),
            send_ctr: 0,
            recv_ctr: 0,
        })
    }
}

/// Encrypted, ordered channel. One nonce counter per direction.
pub struct Channel {
    send: ChaCha20Poly1305,
    recv: ChaCha20Poly1305,
    send_ctr: u64,
    recv_ctr: u64,
}

impl fmt::Debug for Channel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Channel { .. }")
    }
}

fn nonce(ctr: u64) -> Nonce {
    let mut n = [0u8; 12];
    n[..8].copy_from_slice(&ctr.to_le_bytes());
    *Nonce::from_slice(&n)
}

impl Channel {
    pub fn seal(&mut self, pt: &[u8]) -> Vec<u8> {
        let n = nonce(self.send_ctr);
        self.send_ctr = self
            .send_ctr
            .checked_add(1)
            .expect("send counter exhausted; never reuse a nonce");
        self.send
            .encrypt(&n, pt)
            .expect("ChaCha20-Poly1305 encryption cannot fail for in-memory input")
    }

    /// The receive counter advances on every attempt, so the next message
    /// is expected at the next counter even after a failed one.
    pub fn open(&mut self, ct: &[u8]) -> Result<Vec<u8>, PakeError> {
        let n = nonce(self.recv_ctr);
        self.recv_ctr = self.recv_ctr.checked_add(1).ok_or(PakeError::Decrypt)?;
        self.recv.decrypt(&n, ct).map_err(|_| PakeError::Decrypt)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pair(a: &str, b: &str) -> (Result<Channel, PakeError>, Result<Channel, PakeError>) {
        let (hs, ms) = Handshake::start(&Code::parse(a).unwrap(), Side::Sender);
        let (hr, mr) = Handshake::start(&Code::parse(b).unwrap(), Side::Receiver);
        let (ps, pr) = (hs.finish(&mr).unwrap(), hr.finish(&ms).unwrap());
        let (cs, cr) = (ps.my_confirm(), pr.my_confirm());
        (ps.verify(&cr), pr.verify(&cs))
    }
    #[test]
    fn same_code_talks_both_ways() {
        let (s, r) = pair("48291357", "48291357");
        let (mut s, mut r) = (s.unwrap(), r.unwrap());
        assert_eq!(r.open(&s.seal(b"hello")).unwrap(), b"hello");
        assert_eq!(s.open(&r.seal(b"back")).unwrap(), b"back");
    }
    #[test]
    fn wrong_secret_fails_both_sides() {
        let (s, r) = pair("48291357", "48291358");
        assert_eq!(s.unwrap_err(), PakeError::WrongCode);
        assert_eq!(r.unwrap_err(), PakeError::WrongCode);
    }
    #[test]
    fn tampered_or_replayed_rejected() {
        let (s, r) = pair("48291357", "48291357");
        let (mut s, mut r) = (s.unwrap(), r.unwrap());
        let mut m = s.seal(b"x");
        m[0] ^= 1;
        assert_eq!(r.open(&m).unwrap_err(), PakeError::Decrypt);
        let m1 = s.seal(b"a");
        r.open(&m1).unwrap();
        assert_eq!(r.open(&m1).unwrap_err(), PakeError::Decrypt);
    }
}
