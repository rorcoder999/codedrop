use std::ffi::OsString;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathError {
    Absolute,
    Traversal,
    Empty,
}

impl std::fmt::Display for PathError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            PathError::Absolute => "absolute path",
            PathError::Traversal => "path traversal",
            PathError::Empty => "empty path",
        })
    }
}
impl std::error::Error for PathError {}

const RESERVED: [&str; 4] = ["CON", "PRN", "AUX", "NUL"];

fn is_reserved(stem: &str) -> bool {
    let up = stem.trim_end_matches(' ').to_uppercase();
    if RESERVED.contains(&up.as_str()) {
        return true;
    }
    for prefix in ["COM", "LPT"] {
        if let Some(d) = up.strip_prefix(prefix) {
            let mut it = d.chars();
            if let (Some(c), None) = (it.next(), it.next()) {
                if matches!(c, '1'..='9' | '\u{b9}' | '\u{b2}' | '\u{b3}') {
                    return true;
                }
            }
        }
    }
    false
}

fn clean_component(c: &str) -> String {
    let replaced: String = c
        .chars()
        .map(|ch| match ch {
            '<' | '>' | ':' | '"' | '|' | '?' | '*' => '_',
            ch if (ch as u32) < 0x20 => '_',
            ch => ch,
        })
        .collect();
    let trimmed = replaced.trim_end_matches(['.', ' ']);
    let mut s = if trimmed.is_empty() { "_".to_string() } else { trimmed.to_string() };
    let stem = s.split('.').next().unwrap_or("");
    if is_reserved(stem) {
        s.insert(0, '_');
    }
    s
}

/// Turns a peer-supplied relative path into a safe relative `PathBuf`. Never touches the filesystem.
pub fn sanitize_rel(rel: &str) -> Result<PathBuf, PathError> {
    if rel.is_empty() {
        return Err(PathError::Empty);
    }
    if rel.starts_with('/') {
        return Err(PathError::Absolute);
    }
    if rel.contains('\\') {
        return Err(PathError::Traversal);
    }
    let mut out = PathBuf::new();
    for comp in rel.split('/') {
        if comp.is_empty() {
            return Err(PathError::Empty);
        }
        if comp == ".." || comp == "." {
            return Err(PathError::Traversal);
        }
        let b = comp.as_bytes();
        if b.len() == 2 && b[0].is_ascii_alphabetic() && b[1] == b':' {
            return Err(PathError::Absolute);
        }
        out = out.join(clean_component(comp));
    }
    Ok(out)
}

/// `p` with `.codedrop-part` appended to the full file name.
pub fn part_path(final_path: &Path) -> PathBuf {
    let mut s: OsString = final_path.as_os_str().to_owned();
    s.push(".codedrop-part");
    PathBuf::from(s)
}

fn taken(p: &Path) -> bool {
    p.symlink_metadata().is_ok() || part_path(p).symlink_metadata().is_ok()
}

/// `p` if neither it nor its part file exists, else `stem (1).ext`, `stem (2).ext`, ...
pub fn unique_path(p: &Path) -> PathBuf {
    if !taken(p) {
        return p.to_path_buf();
    }
    let name = p.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    let (stem, ext) = match name.rfind('.') {
        Some(i) if i > 0 => (&name[..i], &name[i..]),
        _ => (name.as_str(), ""),
    };
    let mut n = 1u32;
    loop {
        let cand = p.with_file_name(format!("{stem} ({n}){ext}"));
        if !taken(&cand) {
            return cand;
        }
        n += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn rejects_traversal() {
        for bad in ["../x", "a/../../x", "/etc/passwd", "C:/x", "a/C:/b", "a\\..\\b", "", "./a"] {
            assert!(sanitize_rel(bad).is_err(), "{bad}");
        }
    }
    #[test] fn cleans_names() {
        assert_eq!(sanitize_rel("a/b:c?.txt").unwrap(), PathBuf::from("a").join("b_c_.txt"));
        assert_eq!(sanitize_rel("dir/aux.c").unwrap(), PathBuf::from("dir").join("_aux.c"));
        assert_eq!(sanitize_rel("CON").unwrap(), PathBuf::from("_CON"));
        assert_eq!(sanitize_rel("name. ").unwrap(), PathBuf::from("name"));
        assert_eq!(sanitize_rel("x/con.tar.gz").unwrap(), PathBuf::from("x").join("_con.tar.gz"));
        assert_eq!(sanitize_rel("COM1").unwrap(), PathBuf::from("_COM1"));
        assert_eq!(sanitize_rel("COM\u{b9}").unwrap(), PathBuf::from("_COM\u{b9}"));
        assert_eq!(sanitize_rel("lpt\u{b3}.txt").unwrap(), PathBuf::from("_lpt\u{b3}.txt"));
        assert_eq!(sanitize_rel("CON .txt").unwrap(), PathBuf::from("_CON .txt"));
        assert_eq!(sanitize_rel("aux .").unwrap(), PathBuf::from("_aux"));
        assert_eq!(sanitize_rel("COM10.txt").unwrap(), PathBuf::from("COM10.txt"));
        assert_eq!(sanitize_rel("console.txt").unwrap(), PathBuf::from("console.txt"));
    }
    #[test] fn keeps_unicode() {
        assert_eq!(sanitize_rel("फ़ोटो/😀 party.jpg").unwrap(),
                   PathBuf::from("फ़ोटो").join("😀 party.jpg"));
    }
    #[test] fn unique_path_counts_up() {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(d.path().join("a.txt"), "").unwrap();
        std::fs::write(d.path().join("a (1).txt.codedrop-part"), "").unwrap();
        assert_eq!(unique_path(&d.path().join("a.txt")), d.path().join("a (2).txt"));
        assert_eq!(unique_path(&d.path().join("new")), d.path().join("new"));
        std::fs::write(d.path().join(".env"), "").unwrap();
        assert_eq!(unique_path(&d.path().join(".env")), d.path().join(".env (1)"));
    }
}
