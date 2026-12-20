//! The device's self-signed TLS identity for Nearby mode.

use std::fs;
use std::io::{self, Write};
use std::path::Path;

use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair};
use sha2::{Digest, Sha256};

const CERT_FILE: &str = "ls-cert-v2.der";
const KEY_FILE: &str = "ls-key-v2.der";

/// A certificate, its PKCS#8 private key, and the certificate fingerprint
/// (lowercase hex SHA-256 of `cert_der`).
#[derive(Clone)]
pub struct Identity {
    pub cert_der: Vec<u8>,
    pub key_der: Vec<u8>,
    pub fingerprint: String,
}

impl std::fmt::Debug for Identity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Identity")
            .field("fingerprint", &self.fingerprint)
            .finish_non_exhaustive()
    }
}

fn fingerprint_of(cert_der: &[u8]) -> String {
    Sha256::digest(cert_der)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn generate() -> io::Result<Identity> {
    let other = |e: rcgen::Error| io::Error::new(io::ErrorKind::Other, e);
    let key = KeyPair::generate().map_err(other)?;
    let mut params = CertificateParams::new(vec!["localhost".to_string()]).map_err(other)?;
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, "CodeDrop");
    params.distinguished_name = dn;
    params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    // 10-year validity (matches LocalSend's own cert window; avoids >2038/2049 rejections).
    params.not_before = rcgen::date_time_ymd(2024, 1, 1);
    params.not_after = rcgen::date_time_ymd(2034, 1, 1);
    let cert_der = params.self_signed(&key).map_err(other)?.der().to_vec();
    Ok(Identity {
        fingerprint: fingerprint_of(&cert_der),
        key_der: key.serialize_der(),
        cert_der,
    })
}

/// Parses a stored pair; `None` if damaged or the key doesn't belong to the cert.
fn parse(cert_der: Vec<u8>, key_der: Vec<u8>) -> Option<Identity> {
    let key = KeyPair::try_from(key_der.as_slice()).ok()?;
    let public = key.public_key_raw();
    if public.is_empty() || !cert_der.windows(public.len()).any(|w| w == public) {
        return None;
    }
    Some(Identity {
        fingerprint: fingerprint_of(&cert_der),
        cert_der,
        key_der,
    })
}

/// Writes through a temp file and renames, so a crash leaves no half file.
fn write_atomic(path: &Path, data: &[u8], private: bool) -> io::Result<()> {
    let tmp = path.with_extension("tmp");
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    if private {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    #[cfg(not(unix))]
    let _ = private;
    let mut f = opts.open(&tmp)?;
    f.write_all(data)?;
    f.sync_all()?;
    drop(f);
    fs::rename(&tmp, path)
}

/// Loads `ls-cert.der` / `ls-key.der` from `dir`, creating the directory and
/// a fresh pair when either file is missing, unreadable as a pair, or the two
/// don't belong together. Real I/O errors are returned.
pub fn load_or_create(dir: &Path) -> io::Result<Identity> {
    fs::create_dir_all(dir)?;
    let (cert_path, key_path) = (dir.join(CERT_FILE), dir.join(KEY_FILE));
    let read = |p: &Path| match fs::read(p) {
        Ok(v) => Ok(Some(v)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    };
    if let (Some(c), Some(k)) = (read(&cert_path)?, read(&key_path)?) {
        if let Some(id) = parse(c, k) {
            return Ok(id);
        }
    }
    let id = generate()?;
    write_atomic(&key_path, &id.key_der, true)?;
    write_atomic(&cert_path, &id.cert_der, false)?;
    Ok(id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_is_stable() {
        let d = tempfile::tempdir().unwrap();
        let a = load_or_create(d.path()).unwrap();
        let b = load_or_create(d.path()).unwrap();
        assert_eq!(a.fingerprint, b.fingerprint);
        assert_eq!(a.fingerprint.len(), 64);
        assert_eq!(a.cert_der, b.cert_der);
    }

    #[test]
    fn creates_missing_directory() {
        let d = tempfile::tempdir().unwrap();
        let sub = d.path().join("a").join("b");
        load_or_create(&sub).unwrap();
        assert!(sub.join(CERT_FILE).is_file() && sub.join(KEY_FILE).is_file());
    }

    #[test]
    fn damaged_or_mismatched_files_are_replaced() {
        let d = tempfile::tempdir().unwrap();
        let a = load_or_create(d.path()).unwrap();
        // Garbage cert.
        fs::write(d.path().join(CERT_FILE), b"junk").unwrap();
        let b = load_or_create(d.path()).unwrap();
        assert_ne!(a.fingerprint, b.fingerprint);
        // Stable again afterwards.
        assert_eq!(load_or_create(d.path()).unwrap().fingerprint, b.fingerprint);
        // Garbage key.
        fs::write(d.path().join(KEY_FILE), b"junk").unwrap();
        let c = load_or_create(d.path()).unwrap();
        assert_ne!(b.fingerprint, c.fingerprint);
        // Key from another identity.
        let other = tempfile::tempdir().unwrap();
        let o = load_or_create(other.path()).unwrap();
        fs::write(d.path().join(KEY_FILE), &o.key_der).unwrap();
        let e = load_or_create(d.path()).unwrap();
        assert_ne!(c.fingerprint, e.fingerprint);
        assert_eq!(parse(e.cert_der.clone(), e.key_der.clone()).unwrap().fingerprint, e.fingerprint);
        // Missing key file.
        fs::remove_file(d.path().join(KEY_FILE)).unwrap();
        assert_ne!(load_or_create(d.path()).unwrap().fingerprint, e.fingerprint);
    }

    #[test]
    #[allow(deprecated)] // same provider call rendezvous.rs uses
    fn rustls_server_accepts_identity() {
        use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
        let d = tempfile::tempdir().unwrap();
        let id = load_or_create(d.path()).unwrap();
        let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());
        rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from(id.cert_der)],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(id.key_der)),
            )
            .unwrap();
    }
}
