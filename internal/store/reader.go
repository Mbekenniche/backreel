package store

import (
	"bufio"
	"cmp"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/klauspost/compress/zstd"
)

// maxLine bounds one record. The API server refuses objects above about 1.5 MiB.
const maxLine = 16 << 20

// ReadAll returns the records of every closed segment in dir, in sequence order.
func ReadAll(dir string) ([]Record, error) {
	paths, err := closedSegments(dir)
	if err != nil {
		return nil, err
	}
	var all []Record
	for _, p := range paths {
		recs, err := readSegment(p)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", filepath.Base(p), err)
		}
		all = append(all, recs...)
	}
	slices.SortStableFunc(all, func(a, b Record) int {
		return cmp.Compare(a.Seq, b.Seq)
	})
	return all, nil
}

func closedSegments(dir string) ([]string, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "seg-*.jsonl.zst"))
	slices.Sort(paths)
	return paths, err
}

// readSegment returns the records of one segment. On an error it also returns the
// records read before it.
func readSegment(path string) ([]Record, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	dec, err := zstd.NewReader(f)
	if err != nil {
		return nil, err
	}
	defer dec.Close()
	sc := bufio.NewScanner(dec)
	sc.Buffer(make([]byte, 0, 64<<10), maxLine)
	var recs []Record
	for sc.Scan() {
		var r Record
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			return recs, err
		}
		recs = append(recs, r)
	}
	return recs, sc.Err()
}

// lastRecord returns the sequence number and time of the last record written.
func lastRecord(dir string) (uint64, time.Time, error) {
	paths, err := closedSegments(dir)
	if err != nil || len(paths) == 0 {
		return 0, time.Time{}, err
	}
	recs, err := readSegment(paths[len(paths)-1])
	if err != nil {
		return 0, time.Time{}, err
	}
	if len(recs) == 0 {
		return 0, time.Time{}, nil
	}
	last := recs[len(recs)-1]
	return last.Seq, last.Time, nil
}
