package csidriver

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// moving returns a node driver with a bucket, the paths of vol-1 on it, its block device
// of size bytes, and the bucket holding the segments of vol-1 named in held.
func moving(t *testing.T, size int64, held ...string) (*Driver, paths) {
	t.Helper()
	dir := t.TempDir()
	d := newDriver(Config{StateDir: filepath.Join(dir, "state"), WrappedDir: filepath.Join(dir, "wrapped")}, nil)
	d.bucket = fakeBucket(t)
	p, err := d.paths("vol-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(p.wrapped, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p.device(), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(p.device(), size); err != nil {
		t.Fatal(err)
	}
	for _, name := range held {
		f := filepath.Join(dir, "upload")
		if err := os.WriteFile(f, []byte("remote "+name), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := d.bucket.Within("volumes/vol-1").Put(context.Background(), name, f); err != nil {
			t.Fatal(err)
		}
	}
	return d, p
}

// local writes the segments named in the journal of p here.
func local(t *testing.T, p paths, segs ...string) {
	t.Helper()
	if err := os.MkdirAll(p.journal(), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range segs {
		if err := os.WriteFile(filepath.Join(p.journal(), name), []byte("local "+name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func segName(n int) string { return fmt.Sprintf("seg-%020d", n) }

func TestAVolumeGoesOnFromTheBucket(t *testing.T) {
	// 3 MiB and a byte: 4 regions, one byte of marks.
	d, p := moving(t, 3<<20+1, segName(1)+".jnl", segName(5)+".jnl", "keyframes/snapshot-1.json")
	if err := d.continueJournal(context.Background(), "vol-1", p); err != nil {
		t.Fatal(err)
	}
	if got := names(t, p.journal()); !slices.Equal(got, []string{"dirty.map", segName(5) + ".jnl"}) {
		t.Errorf("journal %v, want the last segment of the bucket and the marks", got)
	}
	if b, _ := os.ReadFile(filepath.Join(p.journal(), segName(5)+".jnl")); string(b) != "remote "+segName(5)+".jnl" {
		t.Errorf("segment %q, want the bucket's", b)
	}
	if b, _ := os.ReadFile(filepath.Join(p.journal(), "dirty.map")); !slices.Equal(b, []byte{0xff}) {
		t.Errorf("dirty.map %x, want every region marked", b)
	}
}

func TestAJournalLeftBehindIsReplaced(t *testing.T) {
	d, p := moving(t, 1<<20, segName(1)+".jnl", segName(5)+".jnl")
	local(t, p, segName(2)+".jnl", segName(3)+".open", "dirty.map")
	if err := d.continueJournal(context.Background(), "vol-1", p); err != nil {
		t.Fatal(err)
	}
	if got := names(t, p.journal()); !slices.Equal(got, []string{"dirty.map", segName(5) + ".jnl"}) {
		t.Errorf("journal %v, want the one left behind replaced by the bucket's last segment", got)
	}
}

func TestAJournalUpToDateIsKept(t *testing.T) {
	d, p := moving(t, 1<<20, segName(1)+".jnl", segName(5)+".jnl")
	local(t, p, segName(5)+".jnl", segName(6)+".open")
	if err := d.continueJournal(context.Background(), "vol-1", p); err != nil {
		t.Fatal(err)
	}
	if got := names(t, p.journal()); !slices.Equal(got, []string{segName(5) + ".jnl", segName(6) + ".open"}) {
		t.Errorf("journal %v, want it as it was", got)
	}
}

func TestANewVolumeStartsItsJournal(t *testing.T) {
	d, p := moving(t, 1<<20)
	if err := d.continueJournal(context.Background(), "vol-1", p); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(p.journal()); !os.IsNotExist(err) {
		t.Errorf("a journal made for a volume the bucket knows nothing of: %v", err)
	}
}

func TestARestoreIsNotDoneTwice(t *testing.T) {
	d, p := moving(t, 1<<20)
	d.bucket = nil
	local(t, p, segName(1)+".jnl")
	vc := map[string]string{restoreFromKey: "snap-1"}
	if err := d.restore(context.Background(), "vol-1", vc, p); err != nil {
		t.Errorf("err %v, want none: a volume with a journal was restored when first served", err)
	}
}
