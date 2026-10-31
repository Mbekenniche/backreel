package store

import (
	"encoding/json"
	"testing"
	"time"
)

func obj(s string) json.RawMessage { return json.RawMessage(s) }

func TestWriteRotateRead(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	clock := time.Date(2026, 10, 31, 14, 0, 0, 0, time.UTC)
	w.now = func() time.Time { return clock }

	if err := w.Write(Record{Type: Start}); err != nil {
		t.Fatal(err)
	}
	if err := w.Rotate(); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(-time.Second) // the clock goes back
	if err := w.Write(
		Record{Type: Added, Resource: "v1/configmaps", Object: obj(`{"a":1}`)},
		Record{Type: Deleted, Resource: "v1/configmaps", Object: obj(`{"a":1}`)},
	); err != nil {
		t.Fatal(err)
	}

	recs, err := ReadAll(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 {
		t.Fatalf("an open segment must stay hidden: read %d records, want 1", len(recs))
	}

	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	recs, err = ReadAll(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 3 {
		t.Fatalf("read %d records, want 3", len(recs))
	}
	for i, r := range recs {
		if r.Seq != uint64(i+1) {
			t.Errorf("record %d has seq %d", i, r.Seq)
		}
	}
	if recs[1].Time.Before(recs[0].Time) {
		t.Errorf("time went backwards: %s after %s", recs[1].Time, recs[0].Time)
	}
	if string(recs[1].Object) != `{"a":1}` {
		t.Errorf("object = %s", recs[1].Object)
	}
}

func TestNewWriterRecoversAndContinues(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(Record{Type: Start}, Record{Type: Types}); err != nil {
		t.Fatal(err)
	}
	// The run stops without closing its segment, after the encoder flushed it.
	if err := w.enc.Flush(); err != nil {
		t.Fatal(err)
	}
	w.file.Close()

	w2, err := NewWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := w2.Write(Record{Type: Start}); err != nil {
		t.Fatal(err)
	}
	if err := w2.Close(); err != nil {
		t.Fatal(err)
	}
	recs, err := ReadAll(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 3 || recs[2].Seq != 3 {
		t.Fatalf("got %d records, last seq %d: want 3 records numbered on from the first run", len(recs), recs[len(recs)-1].Seq)
	}
}
