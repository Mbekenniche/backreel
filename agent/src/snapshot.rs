//! Snapshots of the disk, the keyframes of the journal: full copies taken while the
//! writes go on, without freezing them.
//!
//! A copy starts once every write before `seq` has completed, and ends when the journal
//! is at `upto`. It holds every write before `seq`, any of the writes from `seq` to
//! `upto`, and none after. Replaying the journal from `seq` writes the blocks in between
//! again, in their order: the copy serves for every consistent point at or after `upto`.

use std::fs;
use std::io;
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

/// Copies the disk in `backing` to `dir`. `seq` is the first write the copy may miss;
/// `upto` is called once the copy is done and returns the next sequence number then.
pub fn take(
    backing: &Path,
    dir: &Path,
    seq: u64,
    now_ns: impl Fn() -> u64,
    upto: impl FnOnce() -> u64,
) -> io::Result<Snapshot> {
    let path = dir.join(name(seq, "img"));
    let tmp = dir.join(name(seq, "img.tmp"));
    let started_ns = now_ns();
    fs::copy(backing, &tmp)?;
    fs::File::open(&tmp)?.sync_data()?;
    let upto = upto();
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
    fs::File::open(&meta_tmp)?.sync_data()?;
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

/// Picks the latest snapshot that serves the consistent point of a flush: every write
/// it may hold comes before the flush.
pub fn choose(snaps: &[Snapshot], flush_seq: u64) -> Option<&Snapshot> {
    snaps
        .iter()
        .filter(|s| s.upto <= flush_seq)
        .max_by_key(|s| s.seq)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn take_list_choose() {
        let dir = tempfile::tempdir().unwrap();
        let disk = dir.path().join("disk.img");
        fs::write(&disk, vec![3u8; 8192]).unwrap();
        let a = take(&disk, dir.path(), 1, || 10, || 1).unwrap();
        let b = take(&disk, dir.path(), 40, || 20, || 55).unwrap();
        assert_eq!(fs::read(&a.path).unwrap(), vec![3u8; 8192]);
        assert_eq!(list(dir.path()).unwrap(), vec![a.clone(), b.clone()]);
        let snaps = list(dir.path()).unwrap();
        assert_eq!(
            choose(&snaps, 30),
            Some(&a),
            "b may hold writes after the flush at 30"
        );
        assert_eq!(choose(&snaps, 55), Some(&b));
        assert_eq!(choose(&snaps, 0), None);
    }
}
