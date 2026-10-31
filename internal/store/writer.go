package store

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
)

// openSuffix hides a segment from readers until it is closed.
const openSuffix = ".open"

// Writer appends records to the current segment. Rotate closes it and makes it readable.
type Writer struct {
	dir string
	now func() time.Time

	mu   sync.Mutex
	seq  uint64
	last time.Time
	path string
	file *os.File
	enc  *zstd.Encoder
}

// NewWriter opens the history in dir. It first closes the segments a stopped run left
// open, keeping the records that can still be read, then continues their numbering.
func NewWriter(dir string) (*Writer, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	if err := recoverOpen(dir); err != nil {
		return nil, err
	}
	seq, last, err := lastRecord(dir)
	if err != nil {
		return nil, err
	}
	return &Writer{dir: dir, now: time.Now, seq: seq, last: last}, nil
}

// Dir returns the directory the writer writes in.
func (w *Writer) Dir() string {
	return w.dir
}

// ContinueAfter makes the numbering and the clock go on after a record kept elsewhere,
// when that record is ahead of the last one in dir.
func (w *Writer) ContinueAfter(seq uint64, t time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if seq > w.seq {
		w.seq = seq
	}
	if t.After(w.last) {
		w.last = t
	}
}

// Write stamps the records with the next sequence numbers and the current time, then
// appends them together: no record from another caller lands between them.
func (w *Writer) Write(recs ...Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.enc == nil {
		if err := w.openSegment(); err != nil {
			return err
		}
	}
	// Time never goes backwards in the history, even when the clock does.
	now := w.now().UTC()
	if now.Before(w.last) {
		now = w.last
	}
	w.last = now
	for i := range recs {
		w.seq++
		recs[i].Seq = w.seq
		recs[i].Time = now
		line, err := json.Marshal(recs[i])
		if err != nil {
			return err
		}
		if _, err := w.enc.Write(append(line, '\n')); err != nil {
			return err
		}
	}
	return nil
}

// Rotate closes the current segment, if there is one, and makes it readable.
func (w *Writer) Rotate() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.enc == nil {
		return nil
	}
	err := w.enc.Close()
	if err == nil {
		err = w.file.Sync()
	}
	if cerr := w.file.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(w.path, strings.TrimSuffix(w.path, openSuffix))
	}
	w.enc, w.file = nil, nil
	return err
}

// Close closes the current segment.
func (w *Writer) Close() error {
	return w.Rotate()
}

func (w *Writer) openSegment() error {
	w.path = filepath.Join(w.dir, segmentName(w.seq+1)+openSuffix)
	f, err := os.OpenFile(w.path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	enc, err := zstd.NewWriter(f)
	if err != nil {
		f.Close()
		return err
	}
	w.file, w.enc = f, enc
	return nil
}

func segmentName(firstSeq uint64) string {
	return fmt.Sprintf("seg-%020d.jsonl.zst", firstSeq)
}

// recoverOpen closes the segments a stopped run left open. A segment cut short keeps
// the records written before the cut.
func recoverOpen(dir string) error {
	open, err := filepath.Glob(filepath.Join(dir, "seg-*.jsonl.zst"+openSuffix))
	if err != nil {
		return err
	}
	for _, path := range open {
		recs, _ := ReadSegment(path)
		if len(recs) > 0 {
			if err := writeSegment(strings.TrimSuffix(path, openSuffix), recs); err != nil {
				return err
			}
		}
		if err := os.Remove(path); err != nil {
			return err
		}
	}
	return nil
}

func writeSegment(path string, recs []Record) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	enc, err := zstd.NewWriter(f)
	if err != nil {
		return err
	}
	for _, r := range recs {
		line, err := json.Marshal(r)
		if err != nil {
			return err
		}
		if _, err := enc.Write(append(line, '\n')); err != nil {
			return err
		}
	}
	if err := enc.Close(); err != nil {
		return err
	}
	return f.Sync()
}
