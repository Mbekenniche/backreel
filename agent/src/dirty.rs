//! The regions of a disk that may not be as the journal says. A write goes to the journal
//! and to the disk at once, and neither is durable before a FLUSH: a crash that leaves no
//! agent to take the disk over can keep a write in one and lose it in the other. Before a
//! write goes to the disk, its regions are marked in a small file, made durable first. A
//! region is unmarked once a sync of the disk covered every write to it and it stayed
//! idle a while, so that the regions in use are not marked again at each write. After
//! such a crash, only marked regions can differ: what they hold, read from the disk, is
//! written to the journal again before the disk is served, and a replay past that point
//! gives the disk back as it is.

use std::fs::{File, OpenOptions};
use std::io;
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::path::Path;

use crate::journal::{now_ns, Full, Header, Kind, Writer};

/// A region is 1 MiB.
pub const REGION_SHIFT: u32 = 20;

/// The marked regions of a disk, kept in `dirty.map` in the journal's directory.
pub struct Dirty {
    file: File,
    size: u64,
    /// One bit per region, as written to the file.
    bits: Vec<u8>,
    /// Per region, the last write noted to it, and when.
    last_seq: Vec<u64>,
    last_ns: Vec<u64>,
}

impl Dirty {
    /// Opens the map of a disk of `size` bytes in dir, with the regions it marks.
    pub fn open(dir: &Path, size: u64) -> io::Result<Dirty> {
        let regions = size.div_ceil(1 << REGION_SHIFT) as usize;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("dirty.map"))?;
        let mut bits = vec![0; regions.div_ceil(8)];
        // A shorter file, or a new one, marks nothing past its end.
        let len = (file.metadata()?.len() as usize).min(bits.len());
        file.read_exact_at(&mut bits[..len], 0)?;
        Ok(Dirty {
            file,
            size,
            bits,
            last_seq: vec![0; regions],
            last_ns: vec![0; regions],
        })
    }

    fn regions(&self, offset: u64, len: u64) -> Range<usize> {
        let first = (offset >> REGION_SHIFT) as usize;
        let end = ((offset + len.max(1) - 1) >> REGION_SHIFT) as usize + 1;
        first.min(self.last_seq.len())..end.min(self.last_seq.len())
    }

    fn is_marked(&self, r: usize) -> bool {
        self.bits[r / 8] & (1 << (r % 8)) != 0
    }

    /// The regions marked, in order.
    pub fn marked(&self) -> Vec<usize> {
        (0..self.last_seq.len())
            .filter(|&r| self.is_marked(r))
            .collect()
    }

    /// Notes the write #seq of `len` bytes at `offset`, before it goes to the disk: its
    /// regions not marked yet are marked, durably.
    pub fn write(&mut self, seq: u64, offset: u64, len: u64) -> io::Result<()> {
        let now = now_ns();
        let mut new = false;
        for r in self.regions(offset, len) {
            self.last_seq[r] = self.last_seq[r].max(seq);
            self.last_ns[r] = now;
            if !self.is_marked(r) {
                self.bits[r / 8] |= 1 << (r % 8);
                new = true;
            }
        }
        if new {
            self.save()?;
            self.file.sync_data()?;
        }
        Ok(())
    }

    /// Unmarks the regions whose every write comes before `durable`, durable on the disk,
    /// and that no write reached for `idle_ns`. Returns how many.
    pub fn clear(&mut self, durable: u64, idle_ns: u64) -> io::Result<usize> {
        let now = now_ns();
        let mut n = 0;
        for r in 0..self.last_seq.len() {
            if self.is_marked(r)
                && self.last_seq[r] < durable
                && now.saturating_sub(self.last_ns[r]) >= idle_ns
            {
                self.bits[r / 8] &= !(1 << (r % 8));
                n += 1;
            }
        }
        // Lost in a crash, an unmarking only leaves more marked than needed: no sync.
        if n > 0 {
            self.save()?;
        }
        Ok(n)
    }

    /// Unmarks every region, durably: the disk and the journal agree, both durable.
    pub fn clear_all(&mut self) -> io::Result<()> {
        self.bits.fill(0);
        self.save()?;
        self.file.sync_data()
    }

    fn save(&self) -> io::Result<()> {
        self.file.write_all_at(&self.bits, 0)
    }
}

/// Writes to the journal, as WRITE records, what the marked regions of the disk hold,
/// makes the journal durable, and unmarks them: after a crash that left no agent to take
/// the disk over, the journal then ends on the disk as it is. Returns the regions and the
/// bytes written.
pub fn correct(dirty: &mut Dirty, disk: &File, j: &mut Writer) -> io::Result<(usize, u64)> {
    // What the disk holds, durable: an agent that died without a crash of the node leaves
    // its writes in the page cache.
    disk.sync_data()?;
    let marked = dirty.marked();
    let mut buf = vec![0; 1 << REGION_SHIFT];
    let mut full: Vec<Full> = Vec::new();
    let mut bytes = 0;
    for &r in &marked {
        let offset = (r as u64) << REGION_SHIFT;
        let len = (dirty.size - offset).min(1 << REGION_SHIFT) as usize;
        disk.read_exact_at(&mut buf[..len], offset)?;
        let h = Header {
            kind: Kind::Write,
            seq: j.take_seq(),
            time_ns: now_ns(),
            offset,
            len: len as u32,
        };
        full.extend(j.append(&h, &buf[..len])?);
        bytes += len as u64;
    }
    full.extend(j.seal());
    for f in &full {
        f.close()?;
    }
    dirty.clear_all()?;
    Ok((marked.len(), bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::journal::JournalReader;
    use std::fs;

    const MIB: u64 = 1 << REGION_SHIFT;

    #[test]
    fn the_marks_outlive_the_agent() {
        let dir = tempfile::tempdir().unwrap();
        let mut d = Dirty::open(dir.path(), 4 * MIB).unwrap();
        // Across the boundary of regions 1 and 2.
        d.write(5, MIB + MIB / 2, MIB).unwrap();
        assert_eq!(Dirty::open(dir.path(), 4 * MIB).unwrap().marked(), [1, 2]);
    }

    #[test]
    fn a_region_is_unmarked_once_synced_and_idle() {
        let dir = tempfile::tempdir().unwrap();
        let mut d = Dirty::open(dir.path(), 4 * MIB).unwrap();
        d.write(5, 0, 4096).unwrap();
        d.write(9, 3 * MIB, 4096).unwrap();
        assert_eq!(
            d.clear(5, 0).unwrap(),
            0,
            "write #5 is not before durable #5"
        );
        assert_eq!(
            d.clear(10, 3_600_000_000_000).unwrap(),
            0,
            "the regions were written just now"
        );
        assert_eq!(d.clear(6, 0).unwrap(), 1);
        assert_eq!(d.marked(), [3]);
        assert_eq!(Dirty::open(dir.path(), 4 * MIB).unwrap().marked(), [3]);
        d.clear_all().unwrap();
        assert!(Dirty::open(dir.path(), 4 * MIB)
            .unwrap()
            .marked()
            .is_empty());
    }

    #[test]
    fn the_journal_ends_on_the_disk_as_it_is() {
        let dir = tempfile::tempdir().unwrap();
        // Two regions and a half: the last one is short.
        let size = 2 * MIB + MIB / 2;
        let disk_path = dir.path().join("disk.img");
        let mut disk = vec![b'A'; size as usize];
        disk[(2 * MIB) as usize..].fill(b'C');
        fs::write(&disk_path, &disk).unwrap();
        let journal = dir.path().join("journal");
        let mut j = Writer::open(&journal, 1 << 20).unwrap();
        let mut d = Dirty::open(dir.path(), size).unwrap();
        // A write that reached the journal and never the disk, and one the other way.
        let seq = j.take_seq();
        d.write(seq, 4096, 4096).unwrap();
        let h = Header {
            kind: Kind::Write,
            seq,
            time_ns: 1,
            offset: 4096,
            len: 4096,
        };
        j.append(&h, &[b'B'; 4096]).unwrap();
        d.write(seq + 1, 2 * MIB, 512).unwrap();

        let file = File::open(&disk_path).unwrap();
        let (regions, bytes) = correct(&mut d, &file, &mut j).unwrap();
        assert_eq!((regions, bytes), (2, MIB + MIB / 2));
        assert!(d.marked().is_empty());

        // The journal, applied in order to zeros, gives the marked regions as the disk.
        let mut rebuilt = vec![0u8; size as usize];
        let mut r = JournalReader::new(&journal, 1).unwrap();
        while let Some(rec) = r.next_record().unwrap() {
            let at = rec.header.offset as usize;
            rebuilt[at..at + rec.data.len()].copy_from_slice(&rec.data);
        }
        assert!(rebuilt[..MIB as usize] == disk[..MIB as usize]);
        assert!(rebuilt[(2 * MIB) as usize..] == disk[(2 * MIB) as usize..]);
    }
}
