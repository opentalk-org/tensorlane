//! Code bundles (design §6): the client packs its project's source as a tar archive and
//! stores it as a content-addressed blob. A node unpacks it once per hash, to find the
//! `pyproject.toml` / `uv.lock` of the job's envs; workers import from it.

use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use fg_core::{Error, Result};

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Unpack a tar archive of regular files and directories into `dest` (once: a finished
/// unpack leaves `.fg-unpacked`). Entries that escape `dest` are refused.
/// The file marking a bundle directory unpacked whole.
pub const UNPACKED: &str = ".fg-unpacked";

pub fn unpack(archive: &Path, dest: &Path) -> Result<()> {
    let done = dest.join(UNPACKED);
    if done.exists() {
        return Ok(());
    }
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = dest.with_extension(format!("tmp-{}-{seq}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp)?;
    let res = unpack_into(archive, &tmp);
    if let Err(e) = res {
        let _ = std::fs::remove_dir_all(&tmp);
        return Err(e);
    }
    if dest.exists() {
        let _ = std::fs::remove_dir_all(&tmp);
        return Ok(());
    }
    if let Some(d) = dest.parent() {
        std::fs::create_dir_all(d)?;
    }
    match std::fs::rename(&tmp, dest) {
        Ok(()) => Ok(()),
        Err(_) if done.exists() => {
            let _ = std::fs::remove_dir_all(&tmp);
            Ok(())
        }
        Err(e) => {
            let _ = std::fs::remove_dir_all(&tmp);
            Err(e.into())
        }
    }
}

fn unpack_into(archive: &Path, tmp: &Path) -> Result<()> {
    let mut f = std::fs::File::open(archive)?;
    let mut header = [0u8; 512];
    let mut pax_path: Option<String> = None;
    let mut pax_size: Option<u64> = None;
    loop {
        if f.read_exact(&mut header).is_err() || header.iter().all(|b| *b == 0) {
            break;
        }
        let name = field(&header[0..100]);
        let prefix = field(&header[345..500]);
        let size = pax_size.take().unwrap_or(octal(&header[124..136])?);
        let kind = header[156];
        let pad = (512 - size % 512) % 512;
        if matches!(kind, b'x' | b'g') {
            let mut body = vec![0u8; size as usize];
            f.read_exact(&mut body)?;
            std::io::copy(&mut (&mut f).take(pad), &mut std::io::sink())?;
            if kind == b'x' {
                parse_pax(&body, &mut pax_path, &mut pax_size);
            }
            continue;
        }
        let path = pax_path.take().unwrap_or_else(|| {
            if prefix.is_empty() {
                name
            } else {
                format!("{prefix}/{name}")
            }
        });
        let rel = safe_relative(&path)?;
        let target = tmp.join(&rel);
        match kind {
            b'0' | 0 => {
                if let Some(d) = target.parent() {
                    std::fs::create_dir_all(d)?;
                }
                let mut out = std::fs::File::create(&target)?;
                std::io::copy(&mut (&mut f).take(size), &mut out)?;
                std::io::copy(&mut (&mut f).take(pad), &mut std::io::sink())?;
            }
            b'5' => std::fs::create_dir_all(&target)?,
            other => {
                return Err(Error::Definition(format!(
                    "bundle entry {path:?} has unsupported type {:?}",
                    other as char
                )));
            }
        }
    }
    std::fs::write(tmp.join(UNPACKED), b"")?;
    Ok(())
}

/// Parse PAX extended header records (`<len> <key>=<value>\n`) for `path` and `size`.
fn parse_pax(mut body: &[u8], path: &mut Option<String>, size: &mut Option<u64>) {
    while let Some(sp) = body.iter().position(|b| *b == b' ') {
        let Ok(len_str) = std::str::from_utf8(&body[..sp]) else {
            break;
        };
        let Ok(len) = len_str.parse::<usize>() else {
            break;
        };
        if len <= sp + 1 || len > body.len() {
            break;
        }
        let record = &body[sp + 1..len];
        let record = record.strip_suffix(b"\n").unwrap_or(record);
        if let Some(eq) = record.iter().position(|b| *b == b'=') {
            let key = &record[..eq];
            let val = &record[eq + 1..];
            if key == b"path" {
                *path = Some(String::from_utf8_lossy(val).into_owned());
            } else if key == b"size"
                && let Ok(s) = std::str::from_utf8(val)
                && let Ok(n) = s.parse::<u64>()
            {
                *size = Some(n);
            }
        }
        body = &body[len..];
    }
}

fn field(b: &[u8]) -> String {
    let end = b.iter().position(|c| *c == 0).unwrap_or(b.len());
    String::from_utf8_lossy(&b[..end]).into_owned()
}

fn octal(b: &[u8]) -> Result<u64> {
    let s = field(b);
    let s = s.trim();
    if s.is_empty() {
        return Ok(0);
    }
    u64::from_str_radix(s, 8).map_err(|_| Error::Definition(format!("bad tar size {s:?}")))
}

fn safe_relative(p: &str) -> Result<PathBuf> {
    let path = Path::new(p);
    let mut out = PathBuf::new();
    for c in path.components() {
        match c {
            Component::Normal(n) => out.push(n),
            Component::CurDir => {}
            _ => {
                return Err(Error::Definition(format!(
                    "bundle entry {p:?} leaves the bundle"
                )));
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A minimal ustar writer for the test (the client writes bundles with Python's tarfile).
    fn tar(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut out = Vec::new();
        for (name, data) in entries {
            let mut h = [0u8; 512];
            h[..name.len()].copy_from_slice(name.as_bytes());
            h[100..107].copy_from_slice(b"0000644");
            let size = format!("{:011o}", data.len());
            h[124..135].copy_from_slice(size.as_bytes());
            h[156] = b'0';
            h[257..262].copy_from_slice(b"ustar");
            h[148..156].copy_from_slice(b"        ");
            let sum: u32 = h.iter().map(|b| *b as u32).sum();
            h[148..155].copy_from_slice(format!("{sum:06o}\0").as_bytes());
            out.extend_from_slice(&h);
            out.extend_from_slice(data);
            out.resize(out.len().div_ceil(512) * 512, 0);
        }
        out.resize(out.len() + 1024, 0);
        out
    }

    #[test]
    fn unpacks_files_once_and_refuses_escapes() {
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("b.tar");
        std::fs::write(&a, tar(&[("pkg/mod.py", b"x = 1\n"), ("uv.lock", b"lock")])).unwrap();
        let dest = dir.path().join("out");
        unpack(&a, &dest).unwrap();
        assert_eq!(std::fs::read(dest.join("pkg/mod.py")).unwrap(), b"x = 1\n");
        assert_eq!(std::fs::read(dest.join("uv.lock")).unwrap(), b"lock");
        unpack(&a, &dest).unwrap();
        let bad = dir.path().join("bad.tar");
        std::fs::write(&bad, tar(&[("../evil.py", b"")])).unwrap();
        assert!(unpack(&bad, &dir.path().join("out2")).is_err());
    }

    #[test]
    fn unpacks_pax_extended_path_headers() {
        let long_path = format!("pkg/{}/mod.py", "a".repeat(120));
        let record_body = format!("path={long_path}\n");
        let mut record_len = record_body.len() + 2;
        loop {
            let candidate = format!("{record_len} {record_body}");
            if candidate.len() == record_len {
                break;
            }
            record_len = candidate.len();
        }
        let pax_data = format!("{record_len} {record_body}");

        let entry = |kind: u8, name: &str, data: &[u8]| -> Vec<u8> {
            let mut h = [0u8; 512];
            h[..name.len().min(100)].copy_from_slice(&name.as_bytes()[..name.len().min(100)]);
            h[100..107].copy_from_slice(b"0000644");
            let size = format!("{:011o}", data.len());
            h[124..135].copy_from_slice(size.as_bytes());
            h[156] = kind;
            h[257..262].copy_from_slice(b"ustar");
            h[148..156].copy_from_slice(b"        ");
            let sum: u32 = h.iter().map(|b| *b as u32).sum();
            h[148..155].copy_from_slice(format!("{sum:06o}\0").as_bytes());
            let mut buf = h.to_vec();
            buf.extend_from_slice(data);
            buf.resize(buf.len().div_ceil(512) * 512, 0);
            buf
        };

        let mut archive = Vec::new();
        archive.extend_from_slice(&entry(b'x', "././@PaxHeader", pax_data.as_bytes()));
        archive.extend_from_slice(&entry(b'0', "truncated", b"v = 42\n"));
        archive.resize(archive.len() + 1024, 0);

        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("pax.tar");
        std::fs::write(&a, archive).unwrap();
        let dest = dir.path().join("out");
        unpack(&a, &dest).unwrap();
        assert_eq!(std::fs::read(dest.join(&long_path)).unwrap(), b"v = 42\n");
    }
}
