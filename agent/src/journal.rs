//! The journal: records one after the other, each a 40-byte header and, for a write, its
//! data. A CRC covers both, so a record cut short by a crash is detected and the journal
//! ends before it.
//!
//! The records go into segments of a few MiB, each a file named after the sequence number
//! of its first record: seg-<seq>.open while records go into it, seg-<seq>.jnl once
//! closed, durable and never written again. Sequence numbers follow each other with no
//! gap, from one segment to the next too: a gap ends the journal, as a damaged record
//! does.
//!
//! Header, little-endian: magic u32, kind u8, 3 bytes of padding, seq u64, time_ns u64,
//! offset u64, len u32, crc u32.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

const MAGIC: u32 = u32::from_le_bytes(*b"BRJ1");
pub const HEADER_LEN: usize = 40;

/// What a record holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// The data written at an offset of the disk.
    Write = 1,
    /// A point where the disk and the journal were durable: every record before it
    /// is part of the consistent state.
    Flush = 2,
    /// The agent stopped cleanly: the disk holds every write before it, durably.
    Stop = 3,
}

/// The header of one record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub kind: Kind,
    pub seq: u64,
    /// Nanoseconds since the Unix epoch, when the record was written.
    pub time_ns: u64,
    pub offset: u64,
    pub len: u32,
}

/// One record read back, with its place in its segment.
#[derive(Debug)]
pub struct Record {
    pub header: Header,
    pub data: Vec<u8>,
    /// Offset of the record in its segment.
    pub at: u64,
}

pub fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

/// The header of a record, its CRC computed over the data that follows it. Written
/// with the data right after it, it makes the record.
pub fn head(h: &Header, data: &[u8]) -> [u8; HEADER_LEN] {
    let mut b = [0u8; HEADER_LEN];
    b[0..4].copy_from_slice(&MAGIC.to_le_bytes());
    b[4] = h.kind as u8;
    b[8..16].copy_from_slice(&h.seq.to_le_bytes());
    b[16..24].copy_from_slice(&h.time_ns.to_le_bytes());
    b[24..32].copy_from_slice(&h.offset.to_le_bytes());
    b[32..36].copy_from_slice(&h.len.to_le_bytes());
    let mut crc = crc32fast::Hasher::new();
    crc.update(&b[..36]);
    crc.update(data);
    b[36..40].copy_from_slice(&crc.finalize().to_le_bytes());
    b
}

fn encode(h: &Header, data: &[u8]) -> Vec<u8> {
    let mut b = head(h, data).to_vec();
    b.extend_from_slice(data);
    b
}

/// A segment file of the journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Segment {
    /// The sequence number of its first record.
    pub first_seq: u64,
    pub path: PathBuf,
    /// Durable, and never written again.
    pub closed: bool,
}

fn segment_path(dir: &Path, first_seq: u64, closed: bool) -> PathBuf {
    let ext = if closed { "jnl" } else { "open" };
    dir.join(format!("seg-{first_seq:020}.{ext}"))
}

/// Lists the segments in dir, in order.
pub fn segments(dir: &Path) -> io::Result<Vec<Segment>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        let Some(rest) = path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_prefix("seg-"))
        else {
            continue;
        };
        let (num, closed) = match (rest.strip_suffix(".jnl"), rest.strip_suffix(".open")) {
            (Some(n), _) => (n, true),
            (_, Some(n)) => (n, false),
            _ => continue,
        };
        if let Ok(first_seq) = num.parse() {
            out.push(Segment {
                first_seq,
                path,
                closed,
            });
        }
    }
    out.sort_by_key(|s| s.first_seq);
    Ok(out)
}

/// Where a record goes: the file of its segment, and the offset in it.
#[derive(Clone, Debug)]
pub struct Place {
    pub file: Arc<File>,
    pub at: u64,
}

/// A segment that takes no more records. Once its records are written, `close` makes it
/// durable and marks it closed.
#[derive(Clone, Debug)]
pub struct Full {
    pub path: PathBuf,
    pub file: Arc<File>,
    /// The sequence number of its last record.
    pub last_seq: u64,
}

impl Full {
    pub fn close(&self) -> io::Result<()> {
        self.file.sync_data()?;
        fs::rename(&self.path, self.path.with_extension("jnl"))
    }
}

/// The segment records go into.
struct Open {
    path: PathBuf,
    file: Arc<File>,
    end: u64,
    last_seq: u64,
    opened_ns: u64,
}

impl Open {
    fn into_full(self) -> Option<Full> {
        (self.end > 0).then_some(Full {
            path: self.path,
            file: self.file,
            last_seq: self.last_seq,
        })
    }
}

/// Appends records to the journal, in its open segment, and opens a new segment when the
/// open one is full.
pub struct Writer {
    dir: PathBuf,
    max_bytes: u64,
    open: Option<Open>,
    next_seq: u64,
    last_kind: Option<Kind>,
    scanned: u64,
}

impl Writer {
    /// Opens the journal in dir, creating it if needed, with segments of at most
    /// `max_bytes`. Only the segments not closed are read, and the last closed one:
    /// whatever a crash cut short, or left after a gap, is cut off, and the numbering
    /// goes on after the last valid record.
    pub fn open(dir: &Path, max_bytes: u64) -> io::Result<Writer> {
        fs::create_dir_all(dir)?;
        let segs = segments(dir)?;
        let mut w = Writer {
            dir: dir.to_path_buf(),
            max_bytes,
            open: None,
            next_seq: 1,
            last_kind: None,
            scanned: 0,
        };
        let mut next = None;
        let last_closed = segs.iter().rfind(|s| s.closed);
        if let Some(seg) = last_closed {
            let s = scan(&seg.path, seg.first_seq)?;
            w.scanned += s.end;
            next = s.last_seq.map(|seq| seq + 1);
            w.last_kind = s.last_kind;
        }
        let mut cut = false;
        for seg in &segs {
            if seg.closed || last_closed.is_some_and(|c| seg.first_seq < c.first_seq) {
                continue;
            }
            // After a damaged record or a gap, nothing is part of the journal.
            if cut || next.is_some_and(|n| seg.first_seq != n) {
                cut = true;
                fs::remove_file(&seg.path)?;
                continue;
            }
            let s = scan(&seg.path, seg.first_seq)?;
            w.scanned += s.end;
            let Some(last_seq) = s.last_seq else {
                fs::remove_file(&seg.path)?;
                continue;
            };
            cut = !s.whole;
            let file = OpenOptions::new().read(true).write(true).open(&seg.path)?;
            file.set_len(s.end)?;
            // The cut is durable before anything is appended after it.
            file.sync_data()?;
            next = Some(last_seq + 1);
            w.last_kind = s.last_kind;
            let open = Open {
                path: seg.path.clone(),
                file: Arc::new(file),
                end: s.end,
                last_seq,
                opened_ns: now_ns(),
            };
            // A segment followed by another one is complete: it is closed now.
            if let Some(full) = w.open.replace(open).and_then(Open::into_full) {
                full.close()?;
            }
        }
        w.next_seq = next.unwrap_or(1);
        Ok(w)
    }

    /// The bytes of journal read on opening.
    pub fn scanned(&self) -> u64 {
        self.scanned
    }

    /// The kind of the last valid record found on opening; None for an empty journal.
    pub fn last_kind(&self) -> Option<Kind> {
        self.last_kind
    }

    /// The sequence number the next record will take.
    pub fn next_seq(&self) -> u64 {
        self.next_seq
    }

    /// Takes the next sequence number, for a record appended later.
    pub fn take_seq(&mut self) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        seq
    }

    /// Reserves the place of the record `seq`, of `data_len` bytes of data, at the end of
    /// the open segment; a new segment opens when that one is full. The caller writes the
    /// record there, its `head` then its data; until then the journal reads as ending
    /// before it. Returns the segment this filled, if any, to close once its records are
    /// written.
    pub fn reserve(&mut self, seq: u64, data_len: usize) -> io::Result<(Place, Option<Full>)> {
        let len = (HEADER_LEN + data_len) as u64;
        let full = match &self.open {
            Some(o) if o.end > 0 && o.end + len > self.max_bytes => self.seal(),
            _ => None,
        };
        if self.open.is_none() {
            let path = segment_path(&self.dir, seq, false);
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&path)?;
            self.open = Some(Open {
                path,
                file: Arc::new(file),
                end: 0,
                last_seq: seq,
                opened_ns: now_ns(),
            });
        }
        let o = self.open.as_mut().unwrap();
        let place = Place {
            file: o.file.clone(),
            at: o.end,
        };
        o.end += len;
        o.last_seq = seq;
        Ok((place, full))
    }

    /// Appends a record at once, with a plain write. Returns the segment this filled, if
    /// any, to close.
    pub fn append(&mut self, h: &Header, data: &[u8]) -> io::Result<Option<Full>> {
        let (place, full) = self.reserve(h.seq, data.len())?;
        place.file.write_all_at(&encode(h, data), place.at)?;
        Ok(full)
    }

    /// Takes the open segment out of use when it holds any record, to close once its
    /// records are written; the next record opens a new segment.
    pub fn seal(&mut self) -> Option<Full> {
        let o = self.open.take()?;
        if o.end == 0 {
            self.open = Some(o);
            return None;
        }
        o.into_full()
    }

    /// When the open segment, holding records, was opened.
    pub fn opened_ns(&self) -> Option<u64> {
        self.open
            .as_ref()
            .filter(|o| o.end > 0)
            .map(|o| o.opened_ns)
    }

    /// The file of the open segment.
    pub fn open_file(&self) -> Option<Arc<File>> {
        self.open.as_ref().map(|o| o.file.clone())
    }

    /// Closes the open segment, once every record appended to it is written: for a
    /// clean stop.
    pub fn close(&mut self) -> io::Result<()> {
        match self.open.take() {
            Some(o) if o.end == 0 => fs::remove_file(&o.path),
            Some(o) => o.into_full().map_or(Ok(()), |f| f.close()),
            None => Ok(()),
        }
    }
}

/// What reading a segment found.
struct Scan {
    /// Where the valid records end.
    end: u64,
    /// The records run to the end of the file.
    whole: bool,
    last_seq: Option<u64>,
    last_kind: Option<Kind>,
}

/// Reads a segment up to its first record that is damaged or out of sequence.
fn scan(path: &Path, first_seq: u64) -> io::Result<Scan> {
    let file = File::open(path)?;
    let len = file.metadata()?.len();
    let mut r = Reader::new(file);
    let mut s = Scan {
        end: 0,
        whole: false,
        last_seq: None,
        last_kind: None,
    };
    let mut expect = first_seq;
    while let Some(rec) = r.next_record()? {
        if rec.header.seq != expect {
            break;
        }
        expect += 1;
        s.end = r.offset();
        s.last_seq = Some(rec.header.seq);
        s.last_kind = Some(rec.header.kind);
    }
    s.whole = s.end == len;
    Ok(s)
}

/// Reads the journal from the record `from` on, segment after segment, up to the first
/// record that is damaged, missing or out of sequence.
pub struct JournalReader {
    segs: std::vec::IntoIter<Segment>,
    reader: Option<Reader<File>>,
    from: u64,
    /// The sequence number the next record must have.
    expect: u64,
    done: bool,
    /// Set when reading stopped on a damaged record or a gap.
    pub damaged: bool,
}

impl JournalReader {
    /// Starts at the segment that holds `from`. Fails when the journal no longer holds
    /// it: its first segment starts after it.
    pub fn new(dir: &Path, from: u64) -> io::Result<JournalReader> {
        let mut segs = segments(dir)?;
        if let Some(first) = segs.first().filter(|s| s.first_seq > from) {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("the journal starts at #{}, after #{from}", first.first_seq),
            ));
        }
        let start = segs.iter().rposition(|s| s.first_seq <= from).unwrap_or(0);
        let segs = segs.split_off(start);
        let expect = segs.first().map_or(from, |s| s.first_seq);
        Ok(JournalReader {
            segs: segs.into_iter(),
            reader: None,
            from,
            expect,
            done: false,
            damaged: false,
        })
    }

    /// Returns the next record, or None at the end of the journal or before a damaged
    /// record or a gap.
    pub fn next_record(&mut self) -> io::Result<Option<Record>> {
        while !self.done {
            if self.reader.is_none() {
                let Some(seg) = self.segs.next() else {
                    self.done = true;
                    break;
                };
                if seg.first_seq != self.expect {
                    self.stop();
                    break;
                }
                self.reader = Some(Reader::new(File::open(&seg.path)?));
            }
            let r = self.reader.as_mut().unwrap();
            match r.next_record()? {
                None if r.damaged => self.stop(),
                None => self.reader = None,
                Some(rec) if rec.header.seq != self.expect => self.stop(),
                Some(rec) => {
                    self.expect += 1;
                    if rec.header.seq >= self.from {
                        return Ok(Some(rec));
                    }
                }
            }
        }
        Ok(None)
    }

    fn stop(&mut self) {
        self.damaged = true;
        self.done = true;
    }
}

/// Reads a segment record by record, up to the first one that is incomplete or does not
/// check out.
pub struct Reader<R: Read> {
    r: BufReader<R>,
    offset: u64,
    /// Set when reading stopped before the end of the file, on a damaged record.
    pub damaged: bool,
}

impl<R: Read> Reader<R> {
    pub fn new(r: R) -> Reader<R> {
        Reader {
            r: BufReader::with_capacity(1 << 20, r),
            offset: 0,
            damaged: false,
        }
    }

    /// Offset of the next record to read.
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// Returns the next valid record, or None at the end of the valid records.
    pub fn next_record(&mut self) -> io::Result<Option<Record>> {
        let mut h = [0u8; HEADER_LEN];
        match read_full(&mut self.r, &mut h)? {
            0 => return Ok(None),
            n if n < HEADER_LEN => {
                self.damaged = true;
                return Ok(None);
            }
            _ => {}
        }
        let kind = match h[4] {
            1 => Kind::Write,
            2 => Kind::Flush,
            3 => Kind::Stop,
            _ => {
                self.damaged = true;
                return Ok(None);
            }
        };
        let u64_at = |i: usize| u64::from_le_bytes(h[i..i + 8].try_into().unwrap());
        let u32_at = |i: usize| u32::from_le_bytes(h[i..i + 4].try_into().unwrap());
        if u32_at(0) != MAGIC {
            self.damaged = true;
            return Ok(None);
        }
        let header = Header {
            kind,
            seq: u64_at(8),
            time_ns: u64_at(16),
            offset: u64_at(24),
            len: u32_at(32),
        };
        let data_len = if kind == Kind::Write {
            header.len as usize
        } else {
            0
        };
        let mut data = vec![0u8; data_len];
        if read_full(&mut self.r, &mut data)? < data_len {
            self.damaged = true;
            return Ok(None);
        }
        let mut crc = crc32fast::Hasher::new();
        crc.update(&h[..36]);
        crc.update(&data);
        if crc.finalize() != u32_at(36) {
            self.damaged = true;
            return Ok(None);
        }
        let at = self.offset;
        self.offset += (HEADER_LEN + data_len) as u64;
        Ok(Some(Record { header, data, at }))
    }
}

fn read_full<R: Read>(r: &mut R, buf: &mut [u8]) -> io::Result<usize> {
    let mut n = 0;
    while n < buf.len() {
        match r.read(&mut buf[n..])? {
            0 => break,
            k => n += k,
        }
    }
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Room for three 512-byte writes in a segment.
    const SMALL: u64 = 3 * (HEADER_LEN as u64 + 512);

    fn header(kind: Kind, seq: u64, offset: u64, len: usize) -> Header {
        Header {
            kind,
            seq,
            time_ns: seq * 1000,
            offset,
            len: len as u32,
        }
    }

    /// Appends n writes of 512 bytes, closing the segments they fill.
    fn writes(w: &mut Writer, n: u64) {
        for _ in 0..n {
            let seq = w.take_seq();
            let full = w
                .append(&header(Kind::Write, seq, seq * 512, 512), &[seq as u8; 512])
                .unwrap();
            if let Some(f) = full {
                f.close().unwrap();
            }
        }
    }

    fn read_all(dir: &Path, from: u64) -> (Vec<u64>, bool) {
        let mut r = JournalReader::new(dir, from).unwrap();
        let seqs =
            std::iter::from_fn(|| r.next_record().unwrap().map(|rec| rec.header.seq)).collect();
        (seqs, r.damaged)
    }

    fn names(dir: &Path) -> Vec<String> {
        segments(dir)
            .unwrap()
            .iter()
            .map(|s| s.path.file_name().unwrap().to_string_lossy().into_owned())
            .collect()
    }

    #[test]
    fn records_go_into_segments_and_read_back_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path(), SMALL).unwrap();
        writes(&mut w, 7);
        assert_eq!(
            names(dir.path()),
            [
                "seg-00000000000000000001.jnl",
                "seg-00000000000000000004.jnl",
                "seg-00000000000000000007.open"
            ]
        );
        assert_eq!(read_all(dir.path(), 1), ((1..=7).collect(), false));
        assert_eq!(
            read_all(dir.path(), 5),
            ((5..=7).collect(), false),
            "from the middle of a segment"
        );
        drop(w);

        let mut w = Writer::open(dir.path(), SMALL).unwrap();
        assert_eq!(w.next_seq(), 8);
        assert_eq!(w.last_kind(), Some(Kind::Write));
        // A clean stop closes the last segment, and is what the journal ends with.
        let seq = w.take_seq();
        assert!(w
            .append(&header(Kind::Stop, seq, 0, 0), &[])
            .unwrap()
            .is_none());
        w.close().unwrap();
        assert!(segments(dir.path()).unwrap().iter().all(|s| s.closed));
        let w = Writer::open(dir.path(), SMALL).unwrap();
        assert_eq!((w.next_seq(), w.last_kind()), (9, Some(Kind::Stop)));
    }

    #[test]
    fn a_record_cut_short_ends_the_journal() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path(), SMALL).unwrap();
        writes(&mut w, 5);
        drop(w);
        // A crash in the middle of the fifth record, in the open segment.
        let open = segments(dir.path()).unwrap().pop().unwrap();
        let len = fs::metadata(&open.path).unwrap().len();
        let f = OpenOptions::new().write(true).open(&open.path).unwrap();
        f.set_len(len - 100).unwrap();
        assert_eq!(read_all(dir.path(), 1), ((1..=4).collect(), true));

        // Reopening cuts the damaged tail off and numbers on after the last valid record.
        let w = Writer::open(dir.path(), SMALL).unwrap();
        assert_eq!(w.next_seq(), 5);
        assert_eq!(
            fs::metadata(&open.path).unwrap().len(),
            (HEADER_LEN + 512) as u64
        );
    }

    #[test]
    fn whatever_follows_a_gap_is_cut_off() {
        // Two segments left open by a crash, the second after a record that never made
        // it: the second only holds writes that were never acknowledged.
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path(), SMALL).unwrap();
        writes(&mut w, 2);
        let seq = w.take_seq();
        let (_, full) = w.reserve(seq, 512).unwrap(); // #3, never written
        assert!(full.is_none());
        let seq = w.take_seq(); // #4, in a new segment
        let (place, full) = w.reserve(seq, 512).unwrap();
        assert!(full.is_some(), "the first segment is full");
        let h = header(Kind::Write, seq, 0, 512);
        place
            .file
            .write_all_at(&encode(&h, &[4; 512]), place.at)
            .unwrap();
        drop((w, full, place));
        assert_eq!(read_all(dir.path(), 1), ((1..=2).collect(), true));

        let w = Writer::open(dir.path(), SMALL).unwrap();
        assert_eq!(w.next_seq(), 3);
        assert_eq!(names(dir.path()), ["seg-00000000000000000001.open"]);
    }

    #[test]
    fn a_record_written_late_holds_back_the_ones_after_it() {
        // Two records reserved in turn, the second written first, as io_uring may.
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path(), 1 << 20).unwrap();
        let a = header(Kind::Write, w.take_seq(), 0, 512);
        let (pa, _) = w.reserve(a.seq, 512).unwrap();
        let b = header(Kind::Write, w.take_seq(), 512, 512);
        let (pb, _) = w.reserve(b.seq, 512).unwrap();
        pb.file.write_all_at(&encode(&b, &[2; 512]), pb.at).unwrap();
        assert_eq!(
            read_all(dir.path(), 1).0,
            Vec::<u64>::new(),
            "the first record is not there yet"
        );
        pa.file.write_all_at(&encode(&a, &[1; 512]), pa.at).unwrap();
        assert_eq!(read_all(dir.path(), 1).0, vec![1, 2]);
    }

    #[test]
    fn a_journal_that_no_longer_holds_a_record_says_so() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path(), SMALL).unwrap();
        writes(&mut w, 7);
        // The first segment was sent away.
        fs::remove_file(&segments(dir.path()).unwrap()[0].path).unwrap();
        assert!(JournalReader::new(dir.path(), 2).is_err());
        assert_eq!(read_all(dir.path(), 4), ((4..=7).collect(), false));
    }

    #[test]
    fn a_flipped_bit_is_caught() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Writer::open(dir.path(), SMALL).unwrap();
        writes(&mut w, 1);
        drop(w);
        let path = &segments(dir.path()).unwrap()[0].path;
        let mut bytes = fs::read(path).unwrap();
        bytes[HEADER_LEN + 10] ^= 0x01;
        fs::write(path, &bytes).unwrap();
        assert_eq!(read_all(dir.path(), 1), (vec![], true));
    }
}
