//! Rebuilds the disk as it was at an instant: the latest snapshot that serves the last
//! FLUSH before the instant, then every write of the journal from the snapshot up to
//! that FLUSH, in order.

use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::Path;

use anyhow::{bail, Context, Result};

use crate::journal::{Kind, Reader};
use crate::snapshot;

/// What a replay did, and how close to the instant asked for it got.
#[derive(Debug, PartialEq, Eq)]
pub struct Report {
    /// The consistent point used: the last FLUSH at or before the instant.
    pub flush_seq: u64,
    pub flush_ns: u64,
    pub snapshot_seq: u64,
    pub writes: u64,
    pub bytes: u64,
    /// Set when the journal ends on a damaged record, as after a crash.
    pub journal_damaged: bool,
}

/// The journal file in a journal directory.
pub fn journal_path(dir: &Path) -> std::path::PathBuf {
    dir.join("journal.bin")
}

/// Finds the last FLUSH at or before at_ns.
fn last_flush(dir: &Path, at_ns: u64) -> Result<(Option<(u64, u64)>, bool)> {
    let mut r = Reader::new(File::open(journal_path(dir))?);
    let mut found = None;
    while let Some(rec) = r.next_record()? {
        if rec.header.time_ns > at_ns {
            break;
        }
        if rec.header.kind == Kind::Flush {
            found = Some((rec.header.seq, rec.header.time_ns));
        }
    }
    Ok((found, r.damaged))
}

/// Writes to `out` the disk as it was at the last FLUSH at or before at_ns.
pub fn replay(dir: &Path, at_ns: u64, out: &Path) -> Result<Report> {
    let (flush, damaged) = last_flush(dir, at_ns).context("read the journal")?;
    let Some((flush_seq, flush_ns)) = flush else {
        bail!("the journal has no consistent point (FLUSH) at or before that instant");
    };
    let snaps = snapshot::list(dir).context("list the snapshots")?;
    let Some(snap) = snapshot::choose(&snaps, flush_seq) else {
        bail!("no snapshot serves the FLUSH #{flush_seq}: the journal before it is not enough");
    };
    fs::copy(&snap.path, out).with_context(|| format!("copy {}", snap.path.display()))?;
    let disk = OpenOptions::new().write(true).open(out)?;

    let mut report = Report {
        flush_seq,
        flush_ns,
        snapshot_seq: snap.seq,
        writes: 0,
        bytes: 0,
        journal_damaged: damaged,
    };
    let mut r = Reader::new(File::open(journal_path(dir))?);
    while let Some(rec) = r.next_record()? {
        let h = rec.header;
        if h.seq >= flush_seq {
            break;
        }
        if h.kind == Kind::Write && h.seq >= snap.seq {
            disk.write_all_at(&rec.data, h.offset)?;
            report.writes += 1;
            report.bytes += rec.data.len() as u64;
        }
    }
    disk.sync_data()?;
    Ok(report)
}

/// Reads a whole file, for tests and checks.
pub fn read(path: &Path) -> io::Result<Vec<u8>> {
    fs::read(path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::journal::{Header, Writer};

    const DISK: usize = 64 * 1024;

    /// A disk and its journal written the way the agent does: each write goes to the
    /// journal first, then to the disk; a FLUSH appends its marker. It keeps the disk
    /// content at each FLUSH, the truth a replay must give back.
    struct Bench {
        dir: tempfile::TempDir,
        disk: Vec<u8>,
        journal: Writer,
        clock: u64,
        truths: Vec<(u64, Vec<u8>)>, // (flush time, disk then)
    }

    impl Bench {
        fn new() -> Bench {
            let dir = tempfile::tempdir().unwrap();
            let journal = Writer::open(&journal_path(dir.path())).unwrap();
            Bench {
                dir,
                disk: vec![0; DISK],
                journal,
                clock: 1_000,
                truths: vec![],
            }
        }

        fn write(&mut self, offset: usize, len: usize, byte: u8) {
            self.clock += 10;
            let seq = self.journal.take_seq();
            let data = vec![byte; len];
            let h = Header {
                kind: Kind::Write,
                seq,
                time_ns: self.clock,
                offset: offset as u64,
                len: len as u32,
            };
            self.journal.append(&h, &data).unwrap();
            self.disk[offset..offset + len].copy_from_slice(&data);
        }

        fn flush(&mut self) {
            self.clock += 10;
            let seq = self.journal.take_seq();
            let h = Header {
                kind: Kind::Flush,
                seq,
                time_ns: self.clock,
                offset: 0,
                len: 0,
            };
            self.journal.append(&h, &[]).unwrap();
            self.truths.push((self.clock, self.disk.clone()));
        }

        /// A snapshot taken now, exact.
        fn snapshot(&mut self) {
            let backing = self.dir.path().join("backing.img");
            fs::write(&backing, &self.disk).unwrap();
            let seq = self.journal.next_seq();
            snapshot::take(&backing, self.dir.path(), seq, || 0, || seq).unwrap();
        }
    }

    /// A pseudo-random sequence, the same on every run.
    struct Lcg(u64);
    impl Lcg {
        fn next(&mut self, n: usize) -> usize {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            ((self.0 >> 33) as usize) % n
        }
    }

    fn random_writes(b: &mut Bench, rng: &mut Lcg, n: usize) {
        for _ in 0..n {
            let len = 512 * (1 + rng.next(8));
            let offset = 512 * rng.next((DISK - len) / 512);
            b.write(offset, len, 1 + rng.next(250) as u8);
            if rng.next(4) == 0 {
                b.flush();
            }
        }
        b.flush();
    }

    #[test]
    fn replay_gives_back_the_disk_at_every_flush() {
        let mut b = Bench::new();
        let mut rng = Lcg(42);
        b.snapshot();
        random_writes(&mut b, &mut rng, 200);
        b.snapshot();
        random_writes(&mut b, &mut rng, 200);
        let out = b.dir.path().join("out.img");
        for (t, truth) in &b.truths {
            // Any instant between this FLUSH and the next gives this FLUSH back.
            replay(b.dir.path(), t + 5, &out).unwrap();
            assert!(
                read(&out).unwrap() == *truth,
                "disk differs at the flush of time {t}"
            );
        }
    }

    #[test]
    fn a_snapshot_taken_during_writes_still_replays_right() {
        // The fuzzy copy: it holds every write before seq, and only some of the writes
        // from seq to upto, as when the copy runs while the writes go on.
        let mut b = Bench::new();
        let mut rng = Lcg(7);
        b.snapshot();
        random_writes(&mut b, &mut rng, 100);
        let seq = b.journal.next_seq();
        let mut fuzzy = b.disk.clone();
        let before = b.disk.clone();
        random_writes(&mut b, &mut rng, 50);
        let upto = b.journal.next_seq();
        // Take half of the 64 KiB from after the writes, half from before.
        fuzzy[..DISK / 2].copy_from_slice(&b.disk[..DISK / 2]);
        fuzzy[DISK / 2..].copy_from_slice(&before[DISK / 2..]);
        let backing = b.dir.path().join("fuzzy.img");
        fs::write(&backing, &fuzzy).unwrap();
        snapshot::take(&backing, b.dir.path(), seq, || 0, || upto).unwrap();
        random_writes(&mut b, &mut rng, 100);

        let out = b.dir.path().join("out.img");
        let truths: Vec<_> = b.truths.iter().filter(|(t, _)| *t > 0).cloned().collect();
        for (t, truth) in &truths {
            let r = replay(b.dir.path(), t + 5, &out).unwrap();
            assert!(
                read(&out).unwrap() == *truth,
                "disk differs at time {t} (snapshot #{})",
                r.snapshot_seq
            );
        }
        let last = truths.last().unwrap();
        assert_eq!(
            replay(b.dir.path(), last.0 + 5, &out).unwrap().snapshot_seq,
            seq,
            "the fuzzy snapshot is used once it serves"
        );
    }

    #[test]
    fn no_flush_before_the_instant_is_an_error() {
        let mut b = Bench::new();
        b.snapshot();
        b.write(0, 512, 9);
        assert!(replay(b.dir.path(), u64::MAX, &b.dir.path().join("out.img")).is_err());
    }
}
