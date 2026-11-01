package csidriver

import (
	"bufio"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"time"
)

// The records of a segment of a journal, as the agent writes them: a header of 40 bytes,
// little-endian, magic "BRJ1", kind u8, 3 bytes of padding, seq u64, time_ns u64, offset
// u64, len u32, and a CRC-32 of the header before it and of the data; then, for a write,
// its data. A segment ends at its first record cut short or damaged.

const (
	headerLen = 40
	kindWrite = 1
	kindFlush = 2
)

var recordMagic = binary.LittleEndian.Uint32([]byte("BRJ1"))

// record is what a header of the journal tells of its record.
type record struct {
	kind   byte
	seq    uint64
	timeNs uint64
}

// eachRecord calls f on the records of the segment at path, in order, until f returns
// false or the segment ends.
func eachRecord(path string, f func(record) bool) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	r := bufio.NewReader(file)
	var h [headerLen]byte
	var data []byte
	for {
		if _, err := io.ReadFull(r, h[:]); errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil
		} else if err != nil {
			return err
		}
		if binary.LittleEndian.Uint32(h[0:4]) != recordMagic {
			return nil
		}
		rec := record{kind: h[4], seq: binary.LittleEndian.Uint64(h[8:16]), timeNs: binary.LittleEndian.Uint64(h[16:24])}
		n := 0
		if rec.kind == kindWrite {
			n = int(binary.LittleEndian.Uint32(h[32:36]))
		}
		if cap(data) < n {
			data = make([]byte, n)
		}
		data = data[:n]
		if _, err := io.ReadFull(r, data); errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil
		} else if err != nil {
			return err
		}
		crc := crc32.NewIEEE()
		crc.Write(h[:36])
		crc.Write(data)
		if crc.Sum32() != binary.LittleEndian.Uint32(h[36:40]) {
			return nil
		}
		if !f(rec) {
			return nil
		}
	}
}

// replayEnds tells whether the segment at path holds the last record a replay of the
// keyframe reads: with an instant, a record after it, which tells the journal reaches
// past it; without one, the FLUSH the keyframe serves first.
func replayEnds(path string, k keyframe, at time.Time) (bool, error) {
	found := false
	err := eachRecord(path, func(r record) bool {
		if at.IsZero() {
			found = r.kind == kindFlush && r.seq >= k.Upto
		} else {
			found = r.timeNs > uint64(at.UnixNano())
		}
		return !found
	})
	return found, err
}
