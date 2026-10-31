package csidriver

import (
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"

	"github.com/Mbekenniche/backreel/internal/remote"
)

// fakeBucket opens s3://journals/node-a on an S3 server held in memory.
func fakeBucket(t *testing.T) *remote.Bucket {
	t.Helper()
	backend := s3mem.New()
	if err := backend.CreateBucket("journals"); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(gofakes3.New(backend).Server())
	t.Cleanup(srv.Close)
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_REGION", "us-east-1")
	b, err := remote.Open("s3://journals/node-a", srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// journal writes the segments from first to last, the last one left open, in the journal
// of a volume.
func journal(t *testing.T, volumes, volume string, first, last int) {
	t.Helper()
	dir := filepath.Join(volumes, volume, "journal")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for n := first; n <= last; n++ {
		ext := ".jnl"
		if n == last {
			ext = ".open"
		}
		name := fmt.Sprintf("seg-%020d%s", n, ext)
		if err := os.WriteFile(filepath.Join(dir, name), []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func names(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}

func TestShipKeepsTheLastClosedSegment(t *testing.T) {
	ctx := context.Background()
	b := fakeBucket(t)
	volumes := t.TempDir()
	journal(t, volumes, "vol-1", 1, 4)
	s := newShipper(b, volumes)
	if err := s.round(ctx); err != nil {
		t.Fatal(err)
	}
	want := []string{"seg-00000000000000000003.jnl", "seg-00000000000000000004.open"}
	if got := names(t, filepath.Join(volumes, "vol-1", "journal")); !slices.Equal(got, want) {
		t.Errorf("left on the node %v, want %v", got, want)
	}
	held, err := b.Within("volumes/vol-1").Names(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want = []string{"seg-00000000000000000001.jnl", "seg-00000000000000000002.jnl", "seg-00000000000000000003.jnl"}
	if !slices.Equal(held, want) {
		t.Errorf("bucket holds %v, want %v", held, want)
	}

	// The open segment closes, another opens; a new shipper, after a restart, sends the
	// new one only, which it learns from the bucket.
	dir := filepath.Join(volumes, "vol-1", "journal")
	if err := os.Rename(filepath.Join(dir, "seg-00000000000000000004.open"), filepath.Join(dir, "seg-00000000000000000004.jnl")); err != nil {
		t.Fatal(err)
	}
	journal(t, volumes, "vol-1", 5, 5)
	if err := newShipper(b, volumes).round(ctx); err != nil {
		t.Fatal(err)
	}
	want = []string{"seg-00000000000000000004.jnl", "seg-00000000000000000005.open"}
	if got := names(t, dir); !slices.Equal(got, want) {
		t.Errorf("left on the node %v, want %v", got, want)
	}
	if held, _ := b.Within("volumes/vol-1").Names(ctx); len(held) != 4 {
		t.Errorf("bucket holds %v, want 4 segments", held)
	}
}
