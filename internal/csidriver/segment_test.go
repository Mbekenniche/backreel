package csidriver

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

// agentSegment is a segment the agent wrote: a FLUSH, a write, a FLUSH, a write, a FLUSH
// and the STOP of a clean stop, #53222 to #53227.
const agentSegment = "testdata/seg-00000000000000053222.jnl"

func kinds(t *testing.T, path string) []byte {
	t.Helper()
	var ks []byte
	if err := eachRecord(path, func(r record) bool { ks = append(ks, r.kind); return true }); err != nil {
		t.Fatal(err)
	}
	return ks
}

func TestTheRecordsOfASegmentOfTheAgent(t *testing.T) {
	var seqs []uint64
	if err := eachRecord(agentSegment, func(r record) bool { seqs = append(seqs, r.seq); return true }); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(seqs, []uint64{53222, 53223, 53224, 53225, 53226, 53227}) {
		t.Errorf("sequence numbers %v, want #53222 to #53227", seqs)
	}
	if got := kinds(t, agentSegment); !slices.Equal(got, []byte{2, 1, 2, 1, 2, 3}) {
		t.Errorf("kinds %v, want FLUSH, write, FLUSH, write, FLUSH, STOP", got)
	}

	b, err := os.ReadFile(agentSegment)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cut := filepath.Join(dir, "cut")
	if err := os.WriteFile(cut, b[:len(b)-10], 0o600); err != nil {
		t.Fatal(err)
	}
	if got := kinds(t, cut); len(got) != 5 {
		t.Errorf("%d records in a segment cut short in its last, want 5", len(got))
	}
	// A byte of the first write's data changed: the journal ends before that write.
	damaged := filepath.Join(dir, "damaged")
	b[headerLen+headerLen+100] ^= 0xff
	if err := os.WriteFile(damaged, b, 0o600); err != nil {
		t.Fatal(err)
	}
	if got := kinds(t, damaged); len(got) != 1 {
		t.Errorf("%d records before a damaged write, want 1", len(got))
	}
}

// encode returns a record as the agent writes it; a write holds 512 bytes.
func encode(kind byte, seq uint64, at time.Time) []byte {
	var data []byte
	if kind == kindWrite {
		data = make([]byte, 512)
	}
	h := make([]byte, headerLen)
	binary.LittleEndian.PutUint32(h[0:4], recordMagic)
	h[4] = kind
	binary.LittleEndian.PutUint64(h[8:16], seq)
	binary.LittleEndian.PutUint64(h[16:24], uint64(at.UnixNano()))
	binary.LittleEndian.PutUint32(h[32:36], uint32(len(data)))
	crc := crc32.NewIEEE()
	crc.Write(h[:36])
	crc.Write(data)
	binary.LittleEndian.PutUint32(h[36:40], crc.Sum32())
	return append(h, data...)
}

func TestTheJournalIsFetchedUpToWhereTheReplayEnds(t *testing.T) {
	t0 := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	s := func(n int) time.Time { return t0.Add(time.Duration(n) * time.Second) }
	// Four segments of a write and a FLUSH each, a second apart: #1-2, #3-4, #5-6, #7-8.
	d, _ := moving(t, 1<<20)
	src := d.bucket.Within("volumes/vol-1")
	for first := 1; first <= 7; first += 2 {
		f := filepath.Join(t.TempDir(), "seg")
		b := append(encode(kindWrite, uint64(first), s(first)), encode(kindFlush, uint64(first+1), s(first+1))...)
		if err := os.WriteFile(f, b, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := src.Put(context.Background(), segName(first)+".jnl", f); err != nil {
			t.Fatal(err)
		}
	}
	k := keyframe{Volume: "vol-1", Lo: 1, Upto: 3}
	for _, c := range []struct {
		name string
		at   time.Time
		want int
	}{
		// The last FLUSH before it is #4; the first record after it, #5.
		{"to an instant: up to a record after it", s(4).Add(time.Second / 2), 3},
		{"to the first point: up to the FLUSH from upto on", time.Time{}, 2},
		{"past the journal: all of it", s(10), 4},
	} {
		t.Run(c.name, func(t *testing.T) {
			n, held, err := d.fetchJournal(context.Background(), k, c.at, t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			if n != c.want || held != 4 {
				t.Errorf("%d segments fetched of %d, want %d of 4", n, held, c.want)
			}
		})
	}
}
