package csidriver

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// fakeAgent answers on the control socket of a volume with the position pos holds.
func fakeAgent(t *testing.T, d *Driver, volume string, pos *atomic.Pointer[position]) {
	t.Helper()
	p, err := d.paths(volume)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(p.state, 0o700); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("unix", p.control())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			b, _ := json.Marshal(pos.Load())
			fmt.Fprintf(c, "%s\n", b)
			c.Close()
		}
	}()
}

func post(t *testing.T, srv *httptest.Server, path, body string) (int, keyframe) {
	t.Helper()
	resp, err := http.Post(srv.URL+path, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var k keyframe
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&k); err != nil {
			t.Fatal(err)
		}
	}
	return resp.StatusCode, k
}

func TestKeyframeKeepsTheFirstLo(t *testing.T) {
	// A short path: a unix socket path is at most 104 bytes on macOS.
	state, err := os.MkdirTemp("", "kf")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(state) })
	d := newDriver(Config{StateDir: state}, nil)
	var pos atomic.Pointer[position]
	pos.Store(&position{Durable: 0, Next: 10})
	fakeAgent(t, d, "vol-1", &pos)
	srv := httptest.NewServer(d.controlHandler())
	t.Cleanup(srv.Close)
	const base = "/volumes/vol-1/keyframes/snapshot-1/"

	if code, _ := post(t, srv, base+"begin", ""); code != http.StatusServiceUnavailable {
		t.Errorf("begin with nothing durable: %d, want 503", code)
	}
	if code, _ := post(t, srv, base+"end", `{"snapshot":"snap-a"}`); code != http.StatusConflict {
		t.Errorf("end before begin: %d, want 409", code)
	}
	pos.Store(&position{Durable: 100, Next: 120})
	if _, k := post(t, srv, base+"begin", ""); k.Lo != 100 {
		t.Errorf("lo %d, want 100", k.Lo)
	}
	// The CO calls again: the snapshot may have been cut before the durable point moved.
	pos.Store(&position{Durable: 150, Next: 170})
	if _, k := post(t, srv, base+"begin", ""); k.Lo != 100 {
		t.Errorf("lo of a begin called again %d, want the first, 100", k.Lo)
	}
	created := time.Date(2026, 10, 31, 22, 0, 0, 0, time.UTC)
	before := time.Now()
	code, k := post(t, srv, base+"end", `{"snapshot":"snap-a","created":"2026-10-31T22:00:00Z"}`)
	if code != http.StatusOK || k.Lo != 100 || k.Upto != 170 || k.Snapshot != "snap-a" || !k.Created.Equal(created) {
		t.Errorf("end: %d %+v, want lo 100, upto 170, snap-a", code, k)
	}
	if k.Earliest.Before(before) || k.Earliest.After(time.Now()) {
		t.Errorf("earliest instant %v, want one taken by end", k.Earliest)
	}
	pos.Store(&position{Durable: 200, Next: 220})
	if _, again := post(t, srv, base+"end", `{"snapshot":"snap-a"}`); again != k {
		t.Errorf("end called again: %+v, want %+v", again, k)
	}

	var saved keyframe
	p, _ := d.paths("vol-1")
	if err := readJSON(filepath.Join(p.keyframes(), "snapshot-1.json"), &saved); err != nil || saved != k {
		t.Errorf("kept %+v (%v), want %+v", saved, err, k)
	}
	if _, err := os.Stat(filepath.Join(p.keyframes(), "snapshot-1.begun")); !os.IsNotExist(err) {
		t.Errorf("the begun keyframe is left: %v", err)
	}
}
