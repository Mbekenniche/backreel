package timeline

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"filippo.io/age"

	"github.com/Mbekenniche/backreel/internal/seal"
	"github.com/Mbekenniche/backreel/internal/store"
)

const cms = "v1/configmaps"

var t0 = time.Date(2026, 10, 31, 14, 0, 0, 0, time.UTC)

func sec(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }

func cm(name, value string) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"apiVersion":"v1","kind":"ConfigMap","metadata":{"namespace":"prod","name":%q,"resourceVersion":"1","managedFields":[{}]},"data":{"k":%q}}`, name, value))
}

func key(name string) Key { return Key{Resource: cms, Namespace: "prod", Name: name} }

// history: "a" is there when recording starts, changes at 10 s and goes at 30 s; "b"
// arrives at 20 s. The watch is lost from 40 s to 50 s, while "b" changes.
func history() []store.Record {
	recs := []store.Record{
		{Time: sec(0), Type: store.Start},
		{Time: sec(0), Type: store.Types, Types: []store.ResourceType{{ID: cms, Version: "v1", Name: "configmaps", Kind: "ConfigMap", Namespaced: true, ShortNames: []string{"cm"}}}},
		{Time: sec(1), Type: store.Snapshot, Resource: cms, Object: cm("a", "1")},
		{Time: sec(1), Type: store.Keyframe, Resource: cms, Count: 1},
		{Time: sec(10), Type: store.Modified, Resource: cms, Object: cm("a", "2")},
		{Time: sec(20), Type: store.Added, Resource: cms, Object: cm("b", "1")},
		{Time: sec(30), Type: store.Deleted, Resource: cms, Object: cm("a", "2")},
		{Time: sec(50), Type: store.Gap, Resource: cms, Since: sec(40)},
		{Time: sec(50), Type: store.Snapshot, Resource: cms, Object: cm("b", "3")},
		{Time: sec(50), Type: store.Keyframe, Resource: cms, Count: 1},
	}
	for i := range recs {
		recs[i].Seq = uint64(i + 1)
	}
	return recs
}

func values(s State) map[string]string {
	out := map[string]string{}
	for k, raw := range s.Objects {
		var o struct {
			Data map[string]string `json:"data"`
		}
		_ = json.Unmarshal(raw, &o)
		out[k.Name] = o.Data["k"]
	}
	return out
}

func TestAt(t *testing.T) {
	tl := New(history())
	tests := []struct {
		at      int
		want    map[string]string
		unknown bool
	}{
		{at: -5, want: map[string]string{}, unknown: true}, // before the history starts
		{at: 0, want: map[string]string{}, unknown: true},  // before the first keyframe
		{at: 5, want: map[string]string{"a": "1"}},
		{at: 15, want: map[string]string{"a": "2"}},
		{at: 25, want: map[string]string{"a": "2", "b": "1"}},
		{at: 35, want: map[string]string{"b": "1"}},
		{at: 45, want: map[string]string{"b": "1"}, unknown: true}, // inside the gap
		{at: 55, want: map[string]string{"b": "3"}},
	}
	for _, tt := range tests {
		s := tl.At(sec(tt.at))
		if got := values(s); !sameValues(got, tt.want) {
			t.Errorf("at %ds: objects %v, want %v", tt.at, got, tt.want)
		}
		if got := slices.Contains(s.Unknown, cms); got != tt.unknown {
			t.Errorf("at %ds: unknown = %v, want %v", tt.at, got, tt.unknown)
		}
	}
}

func sameValues(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

func TestAtIgnoresAKeyframeCutShort(t *testing.T) {
	recs := history()[:3]
	recs = append(recs, store.Record{Seq: 4, Time: sec(1), Type: store.Keyframe, Resource: cms, Count: 2})
	s := New(recs).At(sec(5))
	if len(s.Objects) != 0 || !slices.Contains(s.Unknown, cms) {
		t.Errorf("a keyframe missing a snapshot must not count: objects %v, unknown %v", values(s), s.Unknown)
	}
}

func TestAtKnowsNothingBetweenTwoRuns(t *testing.T) {
	recs := history()
	recs = append(recs, store.Record{Seq: 11, Time: sec(100), Type: store.Start})
	s := New(recs).At(sec(80))
	if !slices.Contains(s.Unknown, cms) {
		t.Errorf("between two runs the state is unknown, got unknown %v", s.Unknown)
	}
}

func TestHistory(t *testing.T) {
	tl := New(history())
	got := func(name string) []string {
		var out []string
		for _, e := range tl.History(key(name)) {
			out = append(out, fmt.Sprintf("%d %s %v", int(e.Time.Sub(t0).Seconds()), e.Type, e.Changed))
		}
		return out
	}
	wantA := []string{"1 SNAPSHOT []", "10 MODIFIED [data.k]", "30 DELETED []", "40 GAP []"}
	if a := got("a"); !slices.Equal(a, wantA) {
		t.Errorf("history of a:\n got %q\nwant %q", a, wantA)
	}
	wantB := []string{"20 ADDED []", "40 GAP []", "50 SNAPSHOT [data.k]"}
	if b := got("b"); !slices.Equal(b, wantB) {
		t.Errorf("history of b:\n got %q\nwant %q", b, wantB)
	}
}

func TestDiff(t *testing.T) {
	tl := New(history())
	changes := Diff(tl.At(sec(5)), tl.At(sec(25)), "prod")
	if len(changes) != 2 {
		t.Fatalf("got %d changes, want 2", len(changes))
	}
	if c := changes[0]; c.Key != key("a") || c.Before == nil || c.After == nil {
		t.Errorf("first change: %+v, want a modified", c.Key)
	}
	if c := changes[1]; c.Key != key("b") || c.Before != nil {
		t.Errorf("second change: %+v, want b created", c.Key)
	}
	if len(Diff(tl.At(sec(5)), tl.At(sec(5)), "")) != 0 {
		t.Error("a state differs from itself")
	}
}

func TestClean(t *testing.T) {
	got := string(Clean(json.RawMessage(`{"metadata":{"name":"a","resourceVersion":"7","generation":2,"managedFields":[{}]},"spec":{"x":1},"status":{"y":2}}`), false))
	want := `{"metadata":{"name":"a"},"spec":{"x":1}}`
	if got != want {
		t.Errorf("Clean = %s, want %s", got, want)
	}
}

func TestResolveType(t *testing.T) {
	types := map[string]store.ResourceType{
		cms:                       {ID: cms, Name: "configmaps", Kind: "ConfigMap", ShortNames: []string{"cm"}},
		"apps/v1/deployments":     {ID: "apps/v1/deployments", Group: "apps", Name: "deployments", Kind: "Deployment", ShortNames: []string{"deploy"}},
		"v1/events":               {ID: "v1/events", Name: "events", Kind: "Event", ShortNames: []string{"ev"}},
		"events.k8s.io/v1/events": {ID: "events.k8s.io/v1/events", Group: "events.k8s.io", Name: "events", Kind: "Event", ShortNames: []string{"ev"}},
	}
	for alias, want := range map[string]string{
		"cm": cms, "configmap": cms, "ConfigMaps": cms,
		"deploy": "apps/v1/deployments", "deployments.apps": "apps/v1/deployments",
		"events": "v1/events", "events.events.k8s.io": "events.k8s.io/v1/events",
	} {
		rt, err := ResolveType(types, alias)
		if err != nil || rt.ID != want {
			t.Errorf("ResolveType(%q) = %q, %v; want %q", alias, rt.ID, err, want)
		}
	}
	if _, err := ResolveType(types, "nope"); err == nil {
		t.Error("an unknown type must be an error")
	}
}

const secrets = "v1/secrets"

func sealedSecret(t *testing.T, id *age.X25519Identity, rv, password string) (json.RawMessage, []byte) {
	t.Helper()
	obj := fmt.Sprintf(`{"apiVersion":"v1","kind":"Secret","metadata":{"namespace":"prod","name":"db","resourceVersion":%q},"data":{"password":%q}}`, rv, password)
	stub, sealed, err := seal.Seal([]byte(obj), []age.Recipient{id.Recipient()})
	if err != nil {
		t.Fatal(err)
	}
	return stub, sealed
}

func TestSealedObjects(t *testing.T) {
	id, _ := age.GenerateX25519Identity()
	stub1, sealed1 := sealedSecret(t, id, "1", "aaa")
	stub2, sealed2 := sealedSecret(t, id, "2", "bbb")
	recs := []store.Record{
		{Seq: 1, Time: sec(0), Type: store.Start},
		{Seq: 2, Time: sec(0), Type: store.Types, Types: []store.ResourceType{{ID: secrets, Version: "v1", Name: "secrets", Kind: "Secret", Namespaced: true}}},
		{Seq: 3, Time: sec(1), Type: store.Snapshot, Resource: secrets, Object: stub1, Sealed: sealed1},
		{Seq: 4, Time: sec(1), Type: store.Keyframe, Resource: secrets, Count: 1},
		{Seq: 5, Time: sec(10), Type: store.Modified, Resource: secrets, Object: stub2, Sealed: sealed2},
	}
	k := Key{Resource: secrets, Namespace: "prod", Name: "db"}

	// Without the key: the Secret is named, marked sealed, and its change still shows.
	tl := New(recs)
	if s := tl.At(sec(5)); !s.Sealed[k] || s.Objects[k] == nil {
		t.Errorf("at 5 s: sealed %v, object %s", s.Sealed[k], s.Objects[k])
	}
	changes := Diff(tl.At(sec(5)), tl.At(sec(15)), "prod")
	if len(changes) != 1 || !changes[0].Sealed {
		t.Errorf("changes = %+v, want the Secret changed and sealed", changes)
	}

	// With the key, Load opens it.
	dir := t.TempDir()
	w, err := store.NewWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range recs {
		if err := w.Write(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	opened, err := Load(dir, []age.Identity{id})
	if err != nil {
		t.Fatal(err)
	}
	s := opened.At(time.Now().Add(time.Minute))
	if s.Sealed[k] || !strings.Contains(string(s.Objects[k]), `"bbb"`) {
		t.Errorf("with the key: sealed %v, object %s", s.Sealed[k], s.Objects[k])
	}
	other, _ := age.GenerateX25519Identity()
	if _, err := Load(dir, []age.Identity{other}); err == nil {
		t.Error("a wrong key must be an error, not a silent stub")
	}
}
