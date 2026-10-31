package record

import (
	"testing"

	"github.com/Mbekenniche/backreel/internal/store"
)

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
