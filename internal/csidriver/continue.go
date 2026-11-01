package csidriver

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// A volume has one journal, wherever it is served: its sequence numbers go on from one
// node to the next. A node that serves a volume for the first time, or again after
// another node did, goes on from the last segment the bucket holds. Numbering from 1, its
// agent would give its segments names the bucket already holds, and the shipper would
// take them for sent.

// seg is a segment of a journal, by name, and the sequence number of its first record.
type seg struct {
	name  string
	first uint64
}

// segments picks out of names the segments with the extension ext. In order: the names
// are, and their numbers are zero-padded.
func segments(names []string, exts ...string) []seg {
	var segs []seg
	for _, n := range names {
		for _, ext := range exts {
			num, ok := strings.CutSuffix(n, ext)
			if ok {
				num, ok = strings.CutPrefix(num, "seg-")
			}
			if !ok {
				continue
			}
			if first, err := strconv.ParseUint(num, 10, 64); err == nil {
				segs = append(segs, seg{n, first})
			}
		}
	}
	return segs
}

// localSegments lists the segments of the journal of a volume on this node.
func localSegments(p paths) ([]seg, error) {
	entries, err := os.ReadDir(p.journal())
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return segments(names, ".jnl", ".open"), nil
}

// continueJournal brings the journal of a volume on this node up to the bucket's, before
// an agent starts on it: when the bucket holds a later segment, the journal here is
// replaced by that segment. The journal here was then left behind by the volume, served
// elsewhere since, or there is none. The node that served the volume last may have gone
// without a clean stop, and its marks of the regions that may differ from the journal
// with it: all regions are marked here. After an unclean stop, the agent then writes the
// whole disk to the journal again; after a clean one, it unmarks them.
func (d *Driver) continueJournal(ctx context.Context, volume string, p paths) error {
	if d.bucket == nil {
		return nil
	}
	src := d.bucket.Within("volumes/" + url.PathEscape(volume))
	names, err := src.Names(ctx)
	if err != nil {
		return err
	}
	remote := segments(names, ".jnl")
	local, err := localSegments(p)
	if err != nil {
		return err
	}
	if len(remote) == 0 || len(local) > 0 && local[len(local)-1].first >= remote[len(remote)-1].first {
		return nil
	}
	last := remote[len(remote)-1]
	if err := os.RemoveAll(p.journal()); err != nil {
		return err
	}
	if err := os.MkdirAll(p.journal(), 0o700); err != nil {
		return err
	}
	// The marks first: a segment without them would be taken for a journal at one with
	// the disk.
	if err := markAllDirty(p); err != nil {
		return err
	}
	if err := src.Get(ctx, last.name, filepath.Join(p.journal(), last.name)); err != nil {
		return err
	}
	var from string
	if len(local) > 0 {
		from = local[len(local)-1].name
	}
	slog.Info("journal continued from the bucket", "volume", volume, "segment", last.name, "left here", from)
	return nil
}

// markAllDirty marks every region of the volume's disk in its dirty.map, the file the
// agent keeps them in: one bit per region of 1 MiB, all set.
func markAllDirty(p paths) error {
	f, err := os.Open(p.device())
	if err != nil {
		return err
	}
	size, err := f.Seek(0, io.SeekEnd)
	f.Close()
	if err != nil {
		return fmt.Errorf("size of %s: %w", p.device(), err)
	}
	regions := (size + 1<<20 - 1) >> 20
	return writeFile(filepath.Join(p.journal(), "dirty.map"), bytes.Repeat([]byte{0xff}, int((regions+7)/8)))
}
