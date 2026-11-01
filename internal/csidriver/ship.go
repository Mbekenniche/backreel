package csidriver

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/Mbekenniche/backreel/internal/remote"
)

// The node sends the journal of each volume to the bucket, under volumes/<volume>/, as
// its segments close. A closed segment never changes, so each one travels once. Once the
// bucket holds a segment, the node removes it, but the last closed one: an agent that
// opens the journal numbers on from it.

// shipper sends the journals of the node to a bucket.
type shipper struct {
	bucket *remote.Bucket
	// volumes holds a directory per volume, its journal inside.
	volumes string
	// held are, per volume, the names the bucket holds.
	held map[string]map[string]bool
}

func newShipper(b *remote.Bucket, volumes string) *shipper {
	return &shipper{bucket: b, volumes: volumes, held: map[string]map[string]bool{}}
}

// run ships every interval until ctx ends.
func (s *shipper) run(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if err := s.round(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("ship the journals", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// round ships what the journals of the node hold and the bucket does not.
func (s *shipper) round(ctx context.Context) error {
	entries, err := os.ReadDir(s.volumes)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	var errs []error
	for _, e := range entries {
		if e.IsDir() {
			if err := s.volume(ctx, e.Name()); err != nil {
				errs = append(errs, fmt.Errorf("volume %s: %w", e.Name(), err))
			}
		}
	}
	return errors.Join(errs...)
}

// volume ships the closed segments of one journal in order, and removes those the bucket
// holds but the last. It stops at the first failure: the rest goes with the next round.
func (s *shipper) volume(ctx context.Context, name string) error {
	b := s.bucket.Within("volumes/" + name)
	held := s.held[name]
	if held == nil {
		names, err := b.Names(ctx)
		if err != nil {
			return err
		}
		held = map[string]bool{}
		for _, n := range names {
			held[n] = true
		}
		s.held[name] = held
	}
	// Zero-padded numbers: the order of the names is that of the segments.
	segs, err := filepath.Glob(filepath.Join(s.volumes, name, "journal", "seg-*.jnl"))
	if err != nil {
		return err
	}
	slices.Sort(segs)
	var shipped int
	var bytes int64
	for i, p := range segs {
		n := filepath.Base(p)
		if !held[n] {
			info, err := os.Stat(p)
			if err != nil {
				return err
			}
			if err := b.Put(ctx, n, p); err != nil {
				return err
			}
			held[n] = true
			shipped++
			bytes += info.Size()
		}
		if i < len(segs)-1 {
			if err := os.Remove(p); err != nil {
				return err
			}
		}
	}
	if shipped > 0 {
		slog.Info("journal shipped", "volume", name, "segments", shipped, "MiB", bytes>>20, "last", filepath.Base(segs[len(segs)-1]))
	}
	// The keyframes are small: the node keeps them too. Each one is also found by its
	// copy, a snapshot or a clone, under snapshots/, sent first: the keyframe under the
	// volume tells both are there.
	keyframes, err := filepath.Glob(filepath.Join(s.volumes, name, "keyframes", "*.json"))
	if err != nil {
		return err
	}
	for _, p := range keyframes {
		n := "keyframes/" + filepath.Base(p)
		if held[n] {
			continue
		}
		var k keyframe
		if err := readJSON(p, &k); err != nil {
			return err
		}
		if err := s.bucket.Within("snapshots").Put(ctx, url.PathEscape(k.Snapshot)+".json", p); err != nil {
			return err
		}
		if err := b.Put(ctx, n, p); err != nil {
			return err
		}
		held[n] = true
		slog.Info("keyframe shipped", "volume", name, "keyframe", n)
	}
	return nil
}
