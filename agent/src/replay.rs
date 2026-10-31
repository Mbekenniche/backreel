//! Rebuilds the disk as it was at an instant: the latest snapshot that serves the last
//! FLUSH before the instant, then every write of the journal from the snapshot up to
//! that FLUSH, in order. Only the journal from the snapshot on is read.
//!
//! A disk rebuilt this way can later be brought forward to a later instant with only the
//! writes in between: a state file next to it says where it stands.

use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};

use crate::journal::{Kind, Reader};
use crate::snapshot::{self, Snapshot};

/// What a replay did, and how close to the instant asked for it got.
#[derive(Debug, PartialEq, Eq)]
pub struct Report {
    /// The consistent point used: the last FLUSH at or before the instant.
    pub flush_seq: u64,
    pub flush_ns: u64,
    pub snapshot_seq: u64,
    /// Set when the disk already in the output was brought forward, instead of a copy
    /// of the snapshot.
    pub updated: bool,
    pub writes: u64,
    pub bytes: u64,
    /// Set when the journal ends on a damaged record, as after a crash.
    pub journal_damaged: bool,
}

/// The journal file in a journal directory.
pub fn journal_path(dir: &Path) -> PathBuf {
    dir.join("journal.bin")
}

/// Where a rebuilt disk stands: the snapshot it came from, the FLUSH it is at, and where
/// that FLUSH starts in the journal.
#[derive(Debug, PartialEq, Eq)]
struct State {
    snapshot: u64,
    flush: u64,
    offset: u64,
}

fn state_path(out: &Path) -> PathBuf {
    let mut p = out.as_os_str().to_owned();
    p.push(".replay");
    PathBuf::from(p)
}

fn read_state(out: &Path) -> Option<State> {
    let text = fs::read_to_string(state_path(out)).ok()?;
    let field = |k: &str| -> Option<u64> {
        text.lines()
            .find_map(|l| l.strip_prefix(k)?.strip_prefix('=')?.parse().ok())
    };
    Some(State {
        snapshot: field("snapshot")?,
        flush: field("flush")?,
        offset: field("offset")?,
    })
}

fn write_state(out: &Path, s: &State) -> io::Result<()> {
    let path = state_path(out);
    let mut tmp = path.clone().into_os_string();
    tmp.push(".tmp");
    let text = format!(
        "snapshot={}\nflush={}\noffset={}\n",
        s.snapshot, s.flush, s.offset
    );
    fs::write(&tmp, text)?;
    fs::rename(&tmp, &path)
}

/// Finds the last FLUSH at or before at_ns, reading the journal from offset.
fn last_flush(journal: &Path, offset: u64, at_ns: u64) -> Result<(Option<(u64, u64)>, bool)> {
    let mut r = Reader::at(File::open(journal)?, offset)?;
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

/// The latest snapshot that serves the last FLUSH at or before at_ns, with that FLUSH
/// and whether the journal read ended damaged. A record written after a snapshot was
/// finished comes after every write the snapshot may hold: only the snapshots finished
/// by the instant count, and the journal is read from each one on, the latest first.
fn find(journal: &Path, snaps: &[Snapshot], at_ns: u64) -> Result<(Snapshot, u64, u64, bool)> {
    for snap in snaps.iter().rev().filter(|s| s.finished_ns <= at_ns) {
        let (flush, damaged) =
            last_flush(journal, snap.offset, at_ns).context("read the journal")?;
        if let Some((seq, ns)) = flush {
            if seq >= snap.upto {
                return Ok((snap.clone(), seq, ns, damaged));
            }
        }
    }
    bail!("no snapshot and consistent point (FLUSH) at or before that instant: it comes before the journal")
}

/// Writes to `out` the disk as it was at the last FLUSH at or before at_ns.
///
/// With `update`, a disk that an earlier replay left in `out`, and that nothing changed
/// since, is brought forward with the writes in between, when it came from the same
/// snapshot and stands at an earlier FLUSH. Otherwise the snapshot is copied.
pub fn replay(dir: &Path, at_ns: u64, out: &Path, update: bool) -> Result<Report> {
    let journal = journal_path(dir);
    let snaps = snapshot::list(dir).context("list the snapshots")?;
    let (snap, flush_seq, flush_ns, damaged) = find(&journal, &snaps, at_ns)?;

    let state = if update { read_state(out) } else { None };
    // The state goes first: a replay cut short leaves a disk that claims nothing.
    match fs::remove_file(state_path(out)) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    let (from_seq, from_offset, updated) = match state {
        Some(s) if s.snapshot == snap.seq && s.flush <= flush_seq => (s.flush, s.offset, true),
        _ => {
            snapshot::copy_sparse(&snap.path, out)
                .with_context(|| format!("copy {}", snap.path.display()))?;
            (snap.seq, snap.offset, false)
        }
    };
    let disk = OpenOptions::new().write(true).open(out)?;

    let mut report = Report {
        flush_seq,
        flush_ns,
        snapshot_seq: snap.seq,
        updated,
        writes: 0,
        bytes: 0,
        journal_damaged: damaged,
    };
    let mut r = Reader::at(File::open(&journal)?, from_offset)?;
    let mut flush_offset = None;
    while let Some(rec) = r.next_record()? {
        let h = rec.header;
        if h.seq >= flush_seq {
            flush_offset = Some(rec.at);
            break;
        }
        if h.kind == Kind::Write && h.seq >= from_seq {
            disk.write_all_at(&rec.data, h.offset)?;
            report.writes += 1;
            report.bytes += rec.data.len() as u64;
        }
    }
    disk.sync_data()?;
    let Some(offset) = flush_offset else {
        bail!("the journal ends before FLUSH #{flush_seq}");
    };
    write_state(
        out,
        &State {
            snapshot: snap.seq,
            flush: flush_seq,
            offset,
        },
    )?;
    Ok(report)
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

        /// A snapshot taken now, exact, finished at the clock's time.
        fn snapshot(&mut self) -> Snapshot {
            let backing = self.dir.path().join("backing.img");
            fs::write(&backing, &self.disk).unwrap();
            let (seq, offset, clock) = (self.journal.next_seq(), self.journal.end(), self.clock);
            snapshot::take(&backing, self.dir.path(), seq, offset, || clock, || Ok(seq)).unwrap()
        }

        fn out(&self) -> PathBuf {
            self.dir.path().join("out.img")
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
        for (t, truth) in &b.truths {
            // Any instant between this FLUSH and the next gives this FLUSH back.
            replay(b.dir.path(), t + 5, &b.out(), false).unwrap();
            assert!(
                fs::read(b.out()).unwrap() == *truth,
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
        let (seq, offset) = (b.journal.next_seq(), b.journal.end());
        let mut fuzzy = b.disk.clone();
        let before = b.disk.clone();
        random_writes(&mut b, &mut rng, 50);
        let (upto, finished) = (b.journal.next_seq(), b.clock);
        // Take half of the 64 KiB from after the writes, half from before.
        fuzzy[..DISK / 2].copy_from_slice(&b.disk[..DISK / 2]);
        fuzzy[DISK / 2..].copy_from_slice(&before[DISK / 2..]);
        let backing = b.dir.path().join("fuzzy.img");
        fs::write(&backing, &fuzzy).unwrap();
        snapshot::take(
            &backing,
            b.dir.path(),
            seq,
            offset,
            || finished,
            || Ok(upto),
        )
        .unwrap();
        random_writes(&mut b, &mut rng, 100);

        for (t, truth) in &b.truths {
            let r = replay(b.dir.path(), t + 5, &b.out(), false).unwrap();
            assert!(
                fs::read(b.out()).unwrap() == *truth,
                "disk differs at time {t} (snapshot #{})",
                r.snapshot_seq
            );
        }
        let last = b.truths.last().unwrap().0;
        assert_eq!(
            replay(b.dir.path(), last + 5, &b.out(), false)
                .unwrap()
                .snapshot_seq,
            seq,
            "the fuzzy snapshot is used once it serves"
        );
    }

    #[test]
    fn only_the_journal_from_the_snapshot_is_read() {
        let mut b = Bench::new();
        let mut rng = Lcg(11);
        b.snapshot();
        random_writes(&mut b, &mut rng, 100);
        let snap = b.snapshot();
        random_writes(&mut b, &mut rng, 100);
        // Garble every byte of the journal before the second snapshot.
        let path = journal_path(b.dir.path());
        let mut bytes = fs::read(&path).unwrap();
        bytes[..snap.offset as usize].fill(0xff);
        fs::write(&path, &bytes).unwrap();

        let (t, truth) = b.truths.last().unwrap();
        replay(b.dir.path(), t + 5, &b.out(), false).unwrap();
        assert!(fs::read(b.out()).unwrap() == *truth);
        let (t, _) = b.truths.first().unwrap();
        assert!(
            replay(b.dir.path(), t + 5, &b.out(), false).is_err(),
            "that part of the journal is gone"
        );
    }

    #[test]
    fn an_update_brings_a_rebuilt_disk_forward() {
        let mut b = Bench::new();
        let mut rng = Lcg(23);
        b.snapshot();
        random_writes(&mut b, &mut rng, 150);
        b.snapshot();
        random_writes(&mut b, &mut rng, 150);
        let mut updates = 0;
        for (t, truth) in &b.truths {
            let r = replay(b.dir.path(), t + 5, &b.out(), true).unwrap();
            assert!(
                fs::read(b.out()).unwrap() == *truth,
                "disk differs at time {t}"
            );
            updates += r.updated as usize;
        }
        assert!(
            updates > b.truths.len() / 2,
            "most replays only add the writes since the last one"
        );

        // Back in time, the snapshot is copied again.
        let (t, truth) = &b.truths[1];
        let r = replay(b.dir.path(), t + 5, &b.out(), true).unwrap();
        assert!(!r.updated);
        assert!(fs::read(b.out()).unwrap() == *truth);
    }

    #[test]
    fn no_flush_before_the_instant_is_an_error() {
        let mut b = Bench::new();
        b.snapshot();
        b.write(0, 512, 9);
        assert!(replay(b.dir.path(), u64::MAX, &b.out(), false).is_err());
    }
}
