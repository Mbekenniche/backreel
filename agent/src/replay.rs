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

use anyhow::{bail, ensure, Context, Result};

use crate::journal::{JournalReader, Kind};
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

/// Where a rebuilt disk stands: the snapshot it came from, and the FLUSH it is at.
#[derive(Debug, PartialEq, Eq)]
struct State {
    snapshot: u64,
    flush: u64,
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
    })
}

fn write_state(out: &Path, s: &State) -> io::Result<()> {
    let path = state_path(out);
    let mut tmp = path.clone().into_os_string();
    tmp.push(".tmp");
    fs::write(
        &tmp,
        format!("snapshot={}\nflush={}\n", s.snapshot, s.flush),
    )?;
    fs::rename(&tmp, &path)
}

/// A FLUSH of the journal: its sequence number and time.
type Flush = (u64, u64);

/// Finds the last FLUSH at or before at_ns, reading the journal from the record `from`.
/// Also tells whether the journal read ended damaged, and whether it went past at_ns.
fn last_flush(dir: &Path, from: u64, at_ns: u64) -> Result<(Option<Flush>, bool, bool)> {
    let mut r = JournalReader::new(dir, from)?;
    let mut found = None;
    let mut past = false;
    while let Some(rec) = r.next_record()? {
        if rec.header.time_ns > at_ns {
            past = true;
            break;
        }
        if rec.header.kind == Kind::Flush {
            found = Some((rec.header.seq, rec.header.time_ns));
        }
    }
    Ok((found, r.damaged, past))
}

/// The latest snapshot that serves the last FLUSH at or before at_ns, with that FLUSH
/// and whether the journal read ended damaged. A record written after a snapshot was
/// finished comes after every write the snapshot may hold: only the snapshots finished
/// by the instant count, and the journal is read from each one on, the latest first.
fn find(dir: &Path, snaps: &[Snapshot], at_ns: u64) -> Result<(Snapshot, u64, u64, bool)> {
    for snap in snaps.iter().rev().filter(|s| s.finished_ns <= at_ns) {
        let (flush, damaged, _) = last_flush(dir, snap.seq, at_ns).context("read the journal")?;
        if let Some((seq, ns)) = flush {
            if seq >= snap.upto {
                return Ok((snap.clone(), seq, ns, damaged));
            }
        }
    }
    bail!("no snapshot and consistent point (FLUSH) at or before that instant: it comes before the journal")
}

/// Writes to `out` the disk as it was at the last FLUSH at or before at_ns, from the
/// snapshots and the journal in dir.
///
/// With `update`, a disk that an earlier replay left in `out`, and that nothing changed
/// since, is brought forward with the writes in between, when it came from the same
/// snapshot and stands at an earlier FLUSH. Otherwise the snapshot is copied.
pub fn replay(dir: &Path, at_ns: u64, out: &Path, update: bool) -> Result<Report> {
    let snaps = snapshot::list(dir).context("list the snapshots")?;
    let (snap, flush_seq, flush_ns, damaged) = find(dir, &snaps, at_ns)?;

    let state = if update { read_state(out) } else { None };
    // The state goes first: a replay cut short leaves a disk that claims nothing.
    match fs::remove_file(state_path(out)) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    let (from, updated) = match state {
        Some(s) if s.snapshot == snap.seq && s.flush <= flush_seq => (s.flush, true),
        _ => {
            snapshot::copy_sparse(&snap.path, out)
                .with_context(|| format!("copy {}", snap.path.display()))?;
            (snap.seq, false)
        }
    };
    let disk = OpenOptions::new().write(true).open(out)?;
    let (writes, bytes) = apply(dir, from, flush_seq, &disk)?;
    write_state(
        out,
        &State {
            snapshot: snap.seq,
            flush: flush_seq,
        },
    )?;
    Ok(Report {
        flush_seq,
        flush_ns,
        snapshot_seq: snap.seq,
        updated,
        writes,
        bytes,
        journal_damaged: damaged,
    })
}

/// Brings to the last FLUSH at or before at_ns a disk that holds a keyframe: a snapshot
/// taken apart from the journal, that holds every write before `lo` and none from `upto`
/// on. The writes from `lo` to that FLUSH are written to the disk in place. The journal
/// must reach past the instant: one that ends before it may lack the last FLUSH before
/// it, and the disk would be older than asked.
pub fn onto(dir: &Path, at_ns: u64, disk: &Path, lo: u64, upto: u64) -> Result<Report> {
    let (flush, damaged, past) = last_flush(dir, lo, at_ns).context("read the journal")?;
    ensure!(
        past,
        "the journal does not reach past that instant yet: the last FLUSH before it may be missing"
    );
    let Some((flush_seq, flush_ns)) = flush else {
        bail!("no consistent point (FLUSH) between the keyframe and that instant");
    };
    ensure!(
        flush_seq >= upto,
        "the last FLUSH before that instant, #{flush_seq}, comes before the keyframe is whole (#{upto})"
    );
    bring(dir, disk, lo, (flush_seq, flush_ns), damaged)
}

/// Brings a disk that holds a keyframe to the first consistent point the keyframe
/// serves: the first FLUSH from `upto` on. Copied while the disk was written, a keyframe
/// alone is no state the disk was ever in.
pub fn onto_first(dir: &Path, disk: &Path, lo: u64, upto: u64) -> Result<Report> {
    let mut r = JournalReader::new(dir, lo).context("read the journal")?;
    let mut flush = None;
    while let Some(rec) = r.next_record()? {
        if rec.header.kind == Kind::Flush && rec.header.seq >= upto {
            flush = Some((rec.header.seq, rec.header.time_ns));
            break;
        }
    }
    let Some(flush) = flush else {
        bail!("the journal holds no consistent point (FLUSH) after the keyframe yet");
    };
    bring(dir, disk, lo, flush, r.damaged)
}

/// Writes to a disk that holds a keyframe the writes from `lo` to a FLUSH.
fn bring(
    dir: &Path,
    disk: &Path,
    lo: u64,
    (flush_seq, flush_ns): Flush,
    damaged: bool,
) -> Result<Report> {
    let f = OpenOptions::new().write(true).open(disk)?;
    let (writes, bytes) = apply(dir, lo, flush_seq, &f)?;
    Ok(Report {
        flush_seq,
        flush_ns,
        snapshot_seq: lo,
        updated: true,
        writes,
        bytes,
        journal_damaged: damaged,
    })
}

/// Writes to the disk the writes of the journal from the record `from` up to FLUSH
/// flush_seq, in order, and makes them durable. Returns how many, and their bytes.
fn apply(dir: &Path, from: u64, flush_seq: u64, disk: &File) -> Result<(u64, u64)> {
    let (mut writes, mut bytes) = (0, 0);
    let mut r = JournalReader::new(dir, from).context("read the journal")?;
    let mut reached = false;
    while let Some(rec) = r.next_record()? {
        let h = rec.header;
        if h.seq >= flush_seq {
            reached = true;
            break;
        }
        if h.kind == Kind::Write {
            disk.write_all_at(&rec.data, h.offset)?;
            writes += 1;
            bytes += rec.data.len() as u64;
        }
    }
    disk.sync_data()?;
    if !reached {
        bail!("the journal ends before FLUSH #{flush_seq}");
    }
    Ok((writes, bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::journal::{self, Header, Writer};

    const DISK: usize = 64 * 1024;
    /// Segments of a few records, so that the journal spans many of them.
    const SEGMENT: u64 = 16 * 1024;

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
            let journal = Writer::open(dir.path(), SEGMENT).unwrap();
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
            self.append(&h, &data);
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
            self.append(&h, &[]);
            self.truths.push((self.clock, self.disk.clone()));
        }

        fn append(&mut self, h: &Header, data: &[u8]) {
            if let Some(full) = self.journal.append(h, data).unwrap() {
                full.close().unwrap();
            }
        }

        /// A snapshot taken now, exact, finished at the clock's time.
        fn snapshot(&mut self) -> Snapshot {
            let backing = self.dir.path().join("backing.img");
            fs::write(&backing, &self.disk).unwrap();
            let (seq, clock) = (self.journal.next_seq(), self.clock);
            snapshot::take(&backing, self.dir.path(), seq, || clock, || Ok(seq)).unwrap()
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
        let seq = b.journal.next_seq();
        let mut fuzzy = b.disk.clone();
        let before = b.disk.clone();
        random_writes(&mut b, &mut rng, 50);
        let (upto, finished) = (b.journal.next_seq(), b.clock);
        // Take half of the 64 KiB from after the writes, half from before.
        fuzzy[..DISK / 2].copy_from_slice(&b.disk[..DISK / 2]);
        fuzzy[DISK / 2..].copy_from_slice(&before[DISK / 2..]);
        let backing = b.dir.path().join("fuzzy.img");
        fs::write(&backing, &fuzzy).unwrap();
        snapshot::take(&backing, b.dir.path(), seq, || finished, || Ok(upto)).unwrap();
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
        // Remove every segment that ends before the second snapshot, as once sent away.
        let segs = journal::segments(b.dir.path()).unwrap();
        for pair in segs.windows(2) {
            if pair[1].first_seq <= snap.seq {
                fs::remove_file(&pair[0].path).unwrap();
            }
        }
        assert!(journal::segments(b.dir.path()).unwrap().len() < segs.len());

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
    fn a_keyframe_is_brought_to_every_flush_it_serves() {
        // A keyframe taken while the writes go on, as a snapshot of the storage would be:
        // nothing of it is in the journal's directory.
        let mut b = Bench::new();
        let mut rng = Lcg(31);
        random_writes(&mut b, &mut rng, 100);
        let lo = b.journal.next_seq();
        let before = b.disk.clone();
        random_writes(&mut b, &mut rng, 50);
        let upto = b.journal.next_seq();
        let mut keyframe = b.disk.clone();
        keyframe[DISK / 2..].copy_from_slice(&before[DISK / 2..]);
        let served = b.truths.len();
        random_writes(&mut b, &mut rng, 100);
        // A record past the last FLUSH: the journal reaches past each instant.
        b.write(0, 512, 1);

        for (i, (t, truth)) in b.truths.iter().enumerate() {
            fs::write(b.out(), &keyframe).unwrap();
            let r = onto(b.dir.path(), t + 5, &b.out(), lo, upto);
            if i < served {
                assert!(
                    r.is_err(),
                    "the keyframe does not serve the flush of time {t}"
                );
            } else {
                r.unwrap();
                assert!(
                    fs::read(b.out()).unwrap() == *truth,
                    "disk differs at the flush of time {t}"
                );
            }
        }
        fs::write(b.out(), &keyframe).unwrap();
        assert!(
            onto(b.dir.path(), u64::MAX, &b.out(), lo, upto).is_err(),
            "the journal does not reach past that instant"
        );

        fs::write(b.out(), &keyframe).unwrap();
        let r = onto_first(b.dir.path(), &b.out(), lo, upto).unwrap();
        let (t, truth) = &b.truths[served];
        assert_eq!(r.flush_ns, *t, "not the first flush the keyframe serves");
        assert!(
            fs::read(b.out()).unwrap() == *truth,
            "disk differs at the first flush the keyframe serves"
        );
    }

    #[test]
    fn a_keyframe_with_no_flush_after_it_is_an_error() {
        let mut b = Bench::new();
        b.write(0, 512, 9);
        b.flush();
        let lo = b.journal.next_seq();
        b.write(512, 512, 7);
        let upto = b.journal.next_seq();
        b.write(1024, 512, 5);
        fs::write(b.out(), &b.disk).unwrap();
        assert!(onto_first(b.dir.path(), &b.out(), lo, upto).is_err());
    }

    #[test]
    fn no_flush_before_the_instant_is_an_error() {
        let mut b = Bench::new();
        b.snapshot();
        b.write(0, 512, 9);
        assert!(replay(b.dir.path(), u64::MAX, &b.out(), false).is_err());
    }
}
