//! Snapshots of the disk, the keyframes of the journal: full copies taken while the
//! writes go on, without freezing them.
//!
//! A copy starts once every write before `seq` has completed, and ends when the journal
//! is at `upto`. It holds every write before `seq`, any of the writes from `seq` to
//! `upto`, and none after. Replaying the journal from `seq` writes the blocks in between
//! again, in their order: the copy serves for every consistent point at or after `upto`.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Seek, SeekFrom};
use std::os::unix::fs::FileExt;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};

/// A complete snapshot: its meta file is written only once the copy is durable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub path: PathBuf,
    pub seq: u64,
    pub upto: u64,
    pub started_ns: u64,
    pub finished_ns: u64,
}

fn name(seq: u64, ext: &str) -> String {
    format!("snap-{seq:020}.{ext}")
}

/// Copies the disk in `backing`, a file or a block device, to `dir`. `seq` is the first
/// write the copy may miss; `upto` is called once the copy is done, makes the journal
/// durable up to then, and returns the next sequence number. A snapshot thus never
/// points past the durable journal.
pub fn take(
    backing: &Path,
    dir: &Path,
    seq: u64,
    now_ns: impl Fn() -> u64,
    upto: impl FnOnce() -> io::Result<u64>,
) -> io::Result<Snapshot> {
    let path = dir.join(name(seq, "img"));
    let tmp = dir.join(name(seq, "img.tmp"));
    let started_ns = now_ns();
    copy_sparse(backing, &tmp)?;
    File::open(&tmp)?.sync_data()?;
    let upto = upto()?;
    fs::rename(&tmp, &path)?;
    let snap = Snapshot {
        path,
        seq,
        upto,
        started_ns,
        finished_ns: now_ns(),
    };
    let meta = format!(
        "seq={}\nupto={}\nstarted_ns={}\nfinished_ns={}\n",
        snap.seq, snap.upto, snap.started_ns, snap.finished_ns
    );
    let meta_tmp = dir.join(name(seq, "meta.tmp"));
    fs::write(&meta_tmp, meta)?;
    File::open(&meta_tmp)?.sync_data()?;
    fs::rename(&meta_tmp, dir.join(name(seq, "meta")))?;
    Ok(snap)
}

/// Lists the complete snapshots in dir, oldest first.
pub fn list(dir: &Path) -> io::Result<Vec<Snapshot>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir)? {
        let p = entry?.path();
        if p.extension().and_then(|e| e.to_str()) != Some("meta") {
            continue;
        }
        let text = fs::read_to_string(&p)?;
        let field = |k: &str| -> Option<u64> {
            text.lines().find_map(|l| {
                l.strip_prefix(k)
                    .and_then(|v| v.strip_prefix('='))
                    .and_then(|v| v.parse().ok())
            })
        };
        if let (Some(seq), Some(upto), Some(started_ns), Some(finished_ns)) = (
            field("seq"),
            field("upto"),
            field("started_ns"),
            field("finished_ns"),
        ) {
            out.push(Snapshot {
                path: dir.join(name(seq, "img")),
                seq,
                upto,
                started_ns,
                finished_ns,
            });
        }
    }
    out.sort_by_key(|s| s.seq);
    Ok(out)
}

/// Copies a file or a block device, and leaves holes where the source has holes or
/// zeros: a disk is mostly empty until it fills up.
pub fn copy_sparse(src: &Path, dst: &Path) -> io::Result<()> {
    let mut from = File::open(src)?;
    // The size of a block device is not its length in the metadata.
    let len = from.seek(SeekFrom::End(0))?;
    let to = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(dst)?;
    to.set_len(len)?;
    let seek = |pos: u64, whence: libc::c_int| -> io::Result<Option<u64>> {
        // SAFETY: lseek on a file descriptor that `from` keeps open.
        match unsafe { libc::lseek(from.as_raw_fd(), pos as libc::off_t, whence) } {
            -1 => match io::Error::last_os_error() {
                // No data after pos.
                e if e.raw_os_error() == Some(libc::ENXIO) => Ok(None),
                e => Err(e),
            },
            p => Ok(Some(p as u64)),
        }
    };
    // A block device does not tell where its holes are: all of it is data.
    let holes = match seek(0, libc::SEEK_DATA) {
        Err(e) if e.raw_os_error() == Some(libc::EINVAL) => false,
        r => r.map(|_| true)?,
    };
    let mut buf = vec![0u8; 1 << 20];
    let mut pos = 0;
    while pos < len {
        let (data, hole) = if holes {
            let Some(data) = seek(pos, libc::SEEK_DATA)? else {
                break;
            };
            (data, seek(data, libc::SEEK_HOLE)?.unwrap_or(len).min(len))
        } else {
            (pos, len)
        };
        let mut at = data;
        while at < hole {
            let want = (hole - at).min(buf.len() as u64) as usize;
            let n = from.read_at(&mut buf[..want], at)?;
            if n == 0 {
                break;
            }
            if buf[..n].iter().any(|&b| b != 0) {
                to.write_all_at(&buf[..n], at)?;
            }
            at += n as u64;
        }
        pos = hole;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn take_and_list() {
        let dir = tempfile::tempdir().unwrap();
        let disk = dir.path().join("disk.img");
        fs::write(&disk, vec![3u8; 8192]).unwrap();
        let a = take(&disk, dir.path(), 1, || 10, || Ok(1)).unwrap();
        let b = take(&disk, dir.path(), 40, || 20, || Ok(55)).unwrap();
        assert_eq!(fs::read(&a.path).unwrap(), vec![3u8; 8192]);
        assert_eq!(list(dir.path()).unwrap(), vec![a, b]);
    }

    #[test]
    fn a_sparse_copy_keeps_data_and_holes() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src.img");
        let dst = dir.path().join("dst.img");
        let f = File::create(&src).unwrap();
        f.set_len(64 << 20).unwrap();
        f.write_all_at(&[7u8; 4096], 1 << 20).unwrap();
        f.write_all_at(&[9u8; 4096], (64 << 20) - 4096).unwrap();
        drop(f);
        copy_sparse(&src, &dst).unwrap();
        assert!(fs::read(&src).unwrap() == fs::read(&dst).unwrap());
    }
}
