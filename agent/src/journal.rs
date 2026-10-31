//! The journal file: records one after the other, each a 40-byte header and, for a
//! write, its data. A CRC covers both, so a record cut short by a crash is detected
//! and the journal ends before it.
//!
//! Header, little-endian: magic u32, kind u8, 3 bytes of padding, seq u64, time_ns u64,
//! offset u64, len u32, crc u32.

use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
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
    /// The agent stopped cleanly: the disk file holds every write before it, durably.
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

/// One record read back, with its place in the file.
#[derive(Debug)]
pub struct Record {
    pub header: Header,
    pub data: Vec<u8>,
    /// Offset of the record in the journal file.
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

/// Appends records to a journal file. Each append is one pwrite at the end, so the
/// records follow each other with no hole, in the order of the calls.
pub struct Writer {
    file: File,
    end: u64,
    next_seq: u64,
    last_kind: Option<Kind>,
    scanned: u64,
}

impl Writer {
    /// Opens the journal in path, creating it if needed. The records after the last
    /// valid one, cut short by a crash, are cut off; the numbering goes on after it.
    pub fn open(path: &Path) -> io::Result<Writer> {
        Writer::open_from(path, &[])
    }

    /// Opens the journal like `open`, but reads it only from the latest of `starts`
    /// that holds. A start is where a record starts and its sequence number, at a point
    /// where every record before it was durable: it holds when that record is there.
    /// When none holds, the whole journal is read.
    pub fn open_from(path: &Path, starts: &[(u64, u64)]) -> io::Result<Writer> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        let len = file.metadata()?.len();
        let mut starts = starts.to_vec();
        starts.sort_by_key(|&(_, seq)| std::cmp::Reverse(seq));
        let mut from = (0, 1);
        for (offset, seq) in starts {
            let holds = offset == len
                || offset < len
                    && Reader::at(file.try_clone()?, offset)?
                        .next_record()?
                        .is_some_and(|rec| rec.header.seq == seq);
            if holds {
                from = (offset, seq);
                break;
            }
        }
        let (end, last, last_kind) = scan(&file, from.0)?;
        file.set_len(end)?;
        // The cut is durable before anything is appended after it.
        file.sync_data()?;
        Ok(Writer {
            file,
            end,
            next_seq: last.map_or(from.1, |seq| seq + 1),
            last_kind,
            scanned: end - from.0,
        })
    }

    /// The bytes of journal read on opening.
    pub fn scanned(&self) -> u64 {
        self.scanned
    }

    /// The kind of the last valid record found on opening; None for an empty journal.
    pub fn last_kind(&self) -> Option<Kind> {
        self.last_kind
    }

    /// Where the next record will start in the file.
    pub fn end(&self) -> u64 {
        self.end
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

    /// Reserves the room of a record of `data_len` bytes at the end, and returns where it
    /// starts. The caller writes the record there, its `head` then its data; until then
    /// the journal reads as ending before it.
    pub fn reserve(&mut self, data_len: usize) -> u64 {
        let at = self.end;
        self.end += (HEADER_LEN + data_len) as u64;
        at
    }

    /// Appends a record and returns its size in the journal.
    pub fn append(&mut self, h: &Header, data: &[u8]) -> io::Result<u64> {
        let rec = encode(h, data);
        self.file.write_all_at(&rec, self.end)?;
        self.end += rec.len() as u64;
        Ok(rec.len() as u64)
    }

    /// Makes every record appended so far durable.
    pub fn sync(&self) -> io::Result<()> {
        self.file.sync_data()
    }

    pub fn file(&self) -> &File {
        &self.file
    }
}

/// Finds, from offset on, the end of the valid records, the last sequence number and
/// the last kind.
fn scan(file: &File, offset: u64) -> io::Result<(u64, Option<u64>, Option<Kind>)> {
    let mut r = Reader::at(file.try_clone()?, offset)?;
    let (mut seq, mut kind) = (None, None);
    while let Some(rec) = r.next_record()? {
        seq = Some(rec.header.seq);
        kind = Some(rec.header.kind);
    }
    Ok((r.offset, seq, kind))
}

/// The file, next to the journal, that keeps a start for `Writer::open_from`: the place
/// and number of a FLUSH marker made durable, so that reopening reads only what came
/// after it. Written often and without sync: one that does not hold is passed over.
pub fn position_path(journal: &Path) -> PathBuf {
    journal.with_extension("pos")
}

pub fn read_position(journal: &Path) -> Option<(u64, u64)> {
    let text = std::fs::read_to_string(position_path(journal)).ok()?;
    let field = |k: &str| -> Option<u64> {
        text.lines()
            .find_map(|l| l.strip_prefix(k)?.strip_prefix('=')?.parse().ok())
    };
    Some((field("offset")?, field("seq")?))
}

pub fn write_position(journal: &Path, offset: u64, seq: u64) -> io::Result<()> {
    let path = position_path(journal);
    let tmp = path.with_extension("pos.tmp");
    std::fs::write(&tmp, format!("offset={offset}\nseq={seq}\n"))?;
    std::fs::rename(&tmp, &path)
}

/// Reads a journal record by record, up to the first one that is incomplete or does
/// not check out.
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

impl Reader<File> {
    /// Reads a journal from `offset`, where a record starts.
    pub fn at(mut file: File, offset: u64) -> io::Result<Reader<File>> {
        file.seek(SeekFrom::Start(offset))?;
        let mut r = Reader::new(file);
        r.offset = offset;
        Ok(r)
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

    fn write(seq: u64, offset: u64, data: &[u8]) -> (Header, Vec<u8>) {
        (
            Header {
                kind: Kind::Write,
                seq,
                time_ns: seq * 1000,
                offset,
                len: data.len() as u32,
            },
            data.to_vec(),
        )
    }

    #[test]
    fn records_round_trip_and_numbering_goes_on() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.bin");
        let mut w = Writer::open(&path).unwrap();
        for i in 0..3 {
            let seq = w.take_seq();
            let (h, d) = write(seq, i * 512, &[i as u8; 512]);
            w.append(&h, &d).unwrap();
        }
        let seq = w.take_seq();
        w.append(
            &Header {
                kind: Kind::Flush,
                seq,
                time_ns: 9,
                offset: 0,
                len: 0,
            },
            &[],
        )
        .unwrap();
        drop(w);

        let mut r = Reader::new(File::open(&path).unwrap());
        let mut got = vec![];
        while let Some(rec) = r.next_record().unwrap() {
            got.push((rec.header.kind, rec.header.seq, rec.data.len()));
        }
        assert_eq!(
            got,
            vec![
                (Kind::Write, 1, 512),
                (Kind::Write, 2, 512),
                (Kind::Write, 3, 512),
                (Kind::Flush, 4, 0)
            ]
        );
        assert!(!r.damaged);
        let mut w = Writer::open(&path).unwrap();
        assert_eq!(w.next_seq(), 5);
        assert_eq!(w.last_kind(), Some(Kind::Flush));

        // A clean stop is what the journal ends with on the next opening.
        let seq = w.take_seq();
        let stop = Header {
            kind: Kind::Stop,
            seq,
            time_ns: 10,
            offset: 0,
            len: 0,
        };
        w.append(&stop, &[]).unwrap();
        drop(w);
        assert_eq!(Writer::open(&path).unwrap().last_kind(), Some(Kind::Stop));
    }

    #[test]
    fn a_record_cut_short_ends_the_journal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.bin");
        let mut w = Writer::open(&path).unwrap();
        for i in 0..2u64 {
            let seq = w.take_seq();
            let (h, d) = write(seq, 0, &[7; 4096]);
            w.append(&h, &d).unwrap();
            let _ = i;
        }
        drop(w);
        // A crash in the middle of the second record.
        let full = std::fs::metadata(&path).unwrap().len();
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(full - 100)
            .unwrap();

        let mut r = Reader::new(File::open(&path).unwrap());
        assert_eq!(r.next_record().unwrap().unwrap().header.seq, 1);
        assert!(r.next_record().unwrap().is_none());
        assert!(r.damaged);

        // Reopening cuts the damaged tail off and numbers on after the last valid record.
        let w = Writer::open(&path).unwrap();
        assert_eq!(w.next_seq(), 2);
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            (HEADER_LEN + 4096) as u64
        );
    }

    /// A journal of ten writes, with where each record starts.
    fn ten_writes(path: &Path) -> Vec<u64> {
        let mut w = Writer::open(path).unwrap();
        let mut starts = vec![];
        for i in 0..10u64 {
            starts.push(w.end());
            let seq = w.take_seq();
            let (h, d) = write(seq, i * 512, &[i as u8; 512]);
            w.append(&h, &d).unwrap();
        }
        starts
    }

    #[test]
    fn reopening_from_a_start_reads_only_the_records_after_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.bin");
        let starts = ten_writes(&path);
        let len = std::fs::metadata(&path).unwrap().len();
        // Garble everything before the seventh record: reopening from it must not look.
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[..starts[6] as usize].fill(0xff);
        std::fs::write(&path, &bytes).unwrap();

        let w = Writer::open_from(&path, &[(starts[2], 3), (starts[6], 7)]).unwrap();
        assert_eq!(w.next_seq(), 11);
        assert_eq!(w.scanned(), len - starts[6]);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), len, "nothing cut");
    }

    #[test]
    fn a_start_that_does_not_hold_is_passed_over() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.bin");
        let starts = ten_writes(&path);
        let len = std::fs::metadata(&path).unwrap().len();
        // A wrong number, a place past the end, then one that holds.
        let w =
            Writer::open_from(&path, &[(starts[5], 9), (len + 40, 12), (starts[3], 4)]).unwrap();
        assert_eq!((w.next_seq(), w.scanned()), (11, len - starts[3]));
        // None holds: the whole journal is read.
        let w = Writer::open_from(&path, &[(starts[5], 9)]).unwrap();
        assert_eq!((w.next_seq(), w.scanned()), (11, len));
        // A start at the very end: nothing to read, the numbering goes on from it.
        let w = Writer::open_from(&path, &[(len, 11)]).unwrap();
        assert_eq!((w.next_seq(), w.scanned()), (11, 0));
    }

    #[test]
    fn a_record_written_late_holds_back_the_ones_after_it() {
        // Two records reserved in turn, the second written first, as io_uring may.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.bin");
        let mut w = Writer::open(&path).unwrap();
        let (a, da) = write(w.take_seq(), 0, &[1; 512]);
        let at_a = w.reserve(da.len());
        let (b, db) = write(w.take_seq(), 512, &[2; 512]);
        let at_b = w.reserve(db.len());
        let file = w.file().try_clone().unwrap();
        file.write_all_at(&head(&b, &db), at_b).unwrap();
        file.write_all_at(&db, at_b + HEADER_LEN as u64).unwrap();
        let seqs = |path: &Path| {
            let mut r = Reader::new(File::open(path).unwrap());
            std::iter::from_fn(|| r.next_record().unwrap().map(|rec| rec.header.seq))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            seqs(&path),
            Vec::<u64>::new(),
            "the first record is not there yet"
        );
        file.write_all_at(&head(&a, &da), at_a).unwrap();
        file.write_all_at(&da, at_a + HEADER_LEN as u64).unwrap();
        assert_eq!(seqs(&path), vec![1, 2]);
    }

    #[test]
    fn a_flipped_bit_is_caught() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.bin");
        let mut w = Writer::open(&path).unwrap();
        let seq = w.take_seq();
        let (h, d) = write(seq, 0, &[1; 512]);
        w.append(&h, &d).unwrap();
        drop(w);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[HEADER_LEN + 10] ^= 0x01;
        std::fs::write(&path, &bytes).unwrap();
        let mut r = Reader::new(File::open(&path).unwrap());
        assert!(r.next_record().unwrap().is_none());
        assert!(r.damaged);
    }
}
