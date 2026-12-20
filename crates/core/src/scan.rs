use crate::wire::{FileEntry, Offer, Outgoing};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

/// Turns the user's selection into the list we offer. Never follows symlinks.
pub fn scan(selection: &[PathBuf]) -> io::Result<Outgoing> {
    let mut out = Outgoing { sources: Vec::new(), offer: Offer::default() };
    for item in selection {
        let name = item
            .file_name()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "selection has no file name"))?
            .to_string_lossy()
            .into_owned();
        let meta = fs::symlink_metadata(item)?;
        if meta.file_type().is_symlink() {
            out.offer.skipped.push(name);
        } else if meta.is_dir() {
            if walk(item, &name, &mut out)? == 0 {
                out.offer.empty_dirs.push(name);
            }
        } else if meta.is_file() {
            push_file(&mut out, item, name, meta.len());
        } else {
            out.offer.skipped.push(name);
        }
    }
    Ok(out)
}

fn push_file(out: &mut Outgoing, src: &Path, rel: String, size: u64) {
    out.sources.push(src.to_path_buf());
    out.offer.files.push(FileEntry { path: rel, size });
}

/// Walks `dir`; returns how many entries it had (skipped symlinks count).
fn walk(dir: &Path, rel: &str, out: &mut Outgoing) -> io::Result<usize> {
    let mut entries: Vec<_> = fs::read_dir(dir)?.collect::<Result<_, _>>()?;
    entries.sort_by_key(|e| e.file_name());
    let count = entries.len();
    for e in entries {
        let child_rel = format!("{rel}/{}", e.file_name().to_string_lossy());
        let path = e.path();
        let meta = fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() {
            out.offer.skipped.push(child_rel);
        } else if meta.is_dir() {
            if walk(&path, &child_rel, out)? == 0 {
                out.offer.empty_dirs.push(child_rel);
            }
        } else if meta.is_file() {
            push_file(out, &path, child_rel, meta.len());
        } else {
            out.offer.skipped.push(child_rel);
        }
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn symlink(src: &Path, dst: &Path) -> std::io::Result<()> {
        #[cfg(unix)]
        { std::os::unix::fs::symlink(src, dst) }
        #[cfg(windows)]
        { std::os::windows::fs::symlink_file(src, dst) }
    }

    #[cfg(unix)]
    #[test]
    fn fifo_is_skipped() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("f");
        fs::create_dir(&dir).unwrap();
        let ok = std::process::Command::new("mkfifo").arg(dir.join("pipe")).status().map(|s| s.success()).unwrap_or(false);
        if !ok { return; }
        fs::write(dir.join("a"), b"1").unwrap();
        let out = scan(&[dir]).unwrap();
        assert_eq!(out.offer.skipped, vec!["f/pipe".to_string()]);
        assert_eq!(out.offer.files.len(), 1);
    }

    #[test]
    fn scan_folder_file_symlink_empty_dir() {
        let d = tempfile::tempdir().unwrap();
        let pics = d.path().join("pics");
        fs::create_dir_all(pics.join("sub")).unwrap();
        fs::create_dir_all(pics.join("empty")).unwrap();
        fs::write(pics.join("x.jpg"), b"xx").unwrap();
        fs::write(pics.join("sub").join("y.jpg"), b"yyy").unwrap();
        let note = d.path().join("note.txt");
        fs::write(&note, b"").unwrap();
        let linked = symlink(&pics.join("x.jpg"), &pics.join("link")).is_ok();

        let out = scan(&[pics.clone(), note.clone()]).unwrap();
        let mut files: Vec<(String, u64)> =
            out.offer.files.iter().map(|f| (f.path.clone(), f.size)).collect();
        files.sort();
        assert_eq!(files, vec![
            ("note.txt".to_string(), 0),
            ("pics/sub/y.jpg".to_string(), 3),
            ("pics/x.jpg".to_string(), 2),
        ]);
        assert_eq!(out.sources.len(), out.offer.files.len());
        for (s, f) in out.sources.iter().zip(&out.offer.files) {
            assert_eq!(fs::metadata(s).unwrap().len(), f.size);
        }
        assert_eq!(out.offer.empty_dirs, vec!["pics/empty".to_string()]);
        if linked {
            assert_eq!(out.offer.skipped, vec!["pics/link".to_string()]);
        }
        assert_eq!(out.offer.total_size(), 5);
    }
}
