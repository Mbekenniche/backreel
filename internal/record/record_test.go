package record

import (
	"strings"
	"testing"

	"filippo.io/age"

	"github.com/Mbekenniche/backreel/internal/seal"
	"github.com/Mbekenniche/backreel/internal/store"
)

func TestSecretsAreSealedBeforeTheyAreWritten(t *testing.T) {
	dir := t.TempDir()
	w, err := store.NewWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	id, _ := age.GenerateX25519Identity()
	res := &resource{
		r:      &Recorder{w: w, opts: Options{Recipients: []age.Recipient{id.Recipient()}}},
		t:      store.ResourceType{ID: "v1/secrets", Version: "v1", Name: "secrets", Kind: "Secret"},
		sealed: isSecrets("", "secrets"),
	}
	obj := `{"apiVersion":"v1","kind":"Secret","metadata":{"namespace":"shop","name":"db"},"data":{"password":"aHVudGVyMg=="}}`
	if err := res.write(store.Record{Type: store.Added, Resource: res.t.ID, Object: []byte(obj)}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	recs, err := store.ReadAll(dir)
	if err != nil || len(recs) != 1 {
		t.Fatalf("read %d records, %v", len(recs), err)
	}
	if strings.Contains(string(recs[0].Object), "password") {
		t.Errorf("the history holds the Secret in clear: %s", recs[0].Object)
	}
	plain, err := seal.Open(recs[0].Sealed, []age.Identity{id})
	if err != nil || string(plain) != obj {
		t.Errorf("sealed object = %s, %v", plain, err)
	}
}

func TestOnlyStatusChanged(t *testing.T) {
	base := `{"metadata":{"name":"p","resourceVersion":"1","managedFields":[{"time":"a"}]},"spec":{"x":1},"status":{"phase":"Pending"}}`
	tests := []struct {
		name string
		b    string
		want bool
	}{
		{"status and server metadata", `{"metadata":{"name":"p","resourceVersion":"2","managedFields":[{"time":"b"}]},"spec":{"x":1},"status":{"phase":"Running"}}`, true},
		{"spec", `{"metadata":{"name":"p","resourceVersion":"2"},"spec":{"x":2},"status":{"phase":"Pending"}}`, false},
		{"labels", `{"metadata":{"name":"p","labels":{"a":"b"}},"spec":{"x":1}}`, false},
		{"not JSON", `{`, false},
	}
	for _, tt := range tests {
		if got := onlyStatusChanged([]byte(base), []byte(tt.b)); got != tt.want {
			t.Errorf("%s: onlyStatusChanged = %v, want %v", tt.name, got, tt.want)
		}
	}
}

func TestMatches(t *testing.T) {
	tests := []struct {
		name, group string
		want        bool
	}{
		{"events", "", true},
		{"events", "events.k8s.io", true},
		{"leases", "coordination.k8s.io", true},
		{"endpointslices", "discovery.k8s.io", true},
		{"endpointslices", "other.io", false},
		{"configmaps", "", false},
	}
	for _, tt := range tests {
		if got := matches(DefaultExclude, tt.name, tt.group); got != tt.want {
			t.Errorf("matches(%s.%s) = %v, want %v", tt.name, tt.group, got, tt.want)
		}
	}
}

func TestKeyframe(t *testing.T) {
	recs := keyframe("v1/configmaps", "42", map[string]object{
		"prod/b": {raw: []byte(`{"b":1}`), rv: "8"},
		"prod/a": {raw: []byte(`{"a":1}`), rv: "7"},
	})
	if len(recs) != 3 {
		t.Fatalf("got %d records, want 2 snapshots and their keyframe", len(recs))
	}
	if recs[0].RV != "7" || recs[1].RV != "8" || recs[0].Type != store.Snapshot {
		t.Errorf("snapshots out of order: %+v", recs[:2])
	}
	if k := recs[2]; k.Type != store.Keyframe || k.Count != 2 || k.RV != "42" {
		t.Errorf("keyframe = %+v", k)
	}
}
