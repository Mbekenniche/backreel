package remote

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"github.com/minio/minio-go/v7"

	"github.com/Mbekenniche/backreel/internal/store"
)

// fakeBucket opens s3://history/cluster-a on an S3 server held in memory.
func fakeBucket(t *testing.T) *Bucket {
	t.Helper()
	srv := httptest.NewServer(gofakes3.New(s3mem.New()).Server())
	t.Cleanup(srv.Close)
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_REGION", "us-east-1")
	b, err := Open("s3://history/cluster-a", srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.client.MakeBucket(context.Background(), "history", minio.MakeBucketOptions{}); err != nil {
		t.Fatal(err)
	}
	return b
}

// segments writes n closed segments of one record each in dir.
func segments(t *testing.T, w *store.Writer, n int) {
	t.Helper()
	for range n {
		if err := w.Write(store.Record{Type: store.Start}); err != nil {
			t.Fatal(err)
		}
		if err := w.Rotate(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestShipSyncLast(t *testing.T) {
	ctx := context.Background()
	b := fakeBucket(t)
	src := t.TempDir()
	w, err := store.NewWriter(src)
	if err != nil {
		t.Fatal(err)
	}
	segments(t, w, 3)

	if n, err := b.Ship(ctx, src); err != nil || n != 3 {
		t.Fatalf("Ship = %d, %v; want 3", n, err)
	}
	if left, _ := store.ClosedSegments(src); len(left) != 0 {
		t.Errorf("%d segments left in the spool after shipping", len(left))
	}
	seq, last, err := b.Last(ctx)
	if err != nil || seq != 3 {
		t.Fatalf("Last = %d, %v; want 3", seq, err)
	}

	dst := t.TempDir()
	if n, err := b.Sync(ctx, dst); err != nil || n != 3 {
		t.Fatalf("Sync = %d, %v; want 3", n, err)
	}
	if n, err := b.Sync(ctx, dst); err != nil || n != 0 {
		t.Errorf("a second Sync = %d, %v; want nothing new", n, err)
	}

	// A recorder that starts on an empty spool numbers on from the bucket.
	w2, err := store.NewWriter(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	w2.ContinueAfter(seq, last)
	segments(t, w2, 1)
	if _, err := b.Ship(ctx, w2.Dir()); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Sync(ctx, dst); err != nil {
		t.Fatal(err)
	}
	recs, err := store.ReadAll(dst)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 4 || recs[3].Seq != 4 {
		t.Errorf("read %d records, last seq %d; want 4 and 4", len(recs), recs[len(recs)-1].Seq)
	}
}

func TestLockMissing(t *testing.T) {
	if _, err := fakeBucket(t).Lock(context.Background()); err == nil {
		t.Error("a bucket without Object Lock must be reported")
	}
}

func TestOpenRejectsBadURLs(t *testing.T) {
	for _, u := range []string{"history/cluster-a", "http://history/a", "s3://", "s3:///a"} {
		if _, err := Open(u, "http://127.0.0.1:9000"); err == nil {
			t.Errorf("Open(%q) must fail", u)
		}
	}
	b, err := Open("s3://history/clusters/a/", "http://127.0.0.1:9000")
	if err != nil || b.bucket != "history" || b.prefix != "clusters/a/" {
		t.Errorf("Open = %+v, %v", b, err)
	}
}
