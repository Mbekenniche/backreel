// Package timeline rebuilds the state of the cluster at any instant from the history.
package timeline

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"filippo.io/age"

	"github.com/Mbekenniche/backreel/internal/seal"
	"github.com/Mbekenniche/backreel/internal/store"
)

// Key identifies an object in the history.
type Key struct {
	Resource  string
	Namespace string
	Name      string
}

func compareKeys(a, b Key) int {
	return cmp.Or(strings.Compare(a.Resource, b.Resource), strings.Compare(a.Namespace, b.Namespace), strings.Compare(a.Name, b.Name))
}

// Gap is a period during which the history of a resource, or of every resource when
// Resource is empty, is unknown. It covers [From, To).
type Gap struct {
	Resource string
	From, To time.Time
}

// Timeline is the history held in memory, in sequence order.
type Timeline struct {
	records []store.Record
	keys    []Key // keys[i] identifies the object of records[i], if it holds one
	gaps    []Gap
	types   map[string]store.ResourceType
}

// Load reads the history in dir. With identities, it decrypts the sealed objects;
// without, they stay stubs that only name them.
func Load(dir string, identities []age.Identity) (*Timeline, error) {
	recs, err := store.ReadAll(dir)
	if err != nil {
		return nil, err
	}
	if len(identities) > 0 {
		for i, r := range recs {
			if len(r.Sealed) == 0 {
				continue
			}
			obj, err := seal.Open(r.Sealed, identities)
			if err != nil {
				k := keyOf(r)
				return nil, fmt.Errorf("decrypt %s %s/%s: %w", r.Resource, k.Namespace, k.Name, err)
			}
			recs[i].Object, recs[i].Sealed = obj, nil
		}
	}
	return New(recs), nil
}

// New builds a timeline from records in sequence order.
func New(records []store.Record) *Timeline {
	t := &Timeline{records: records, keys: make([]Key, len(records)), types: map[string]store.ResourceType{}}
	var prev time.Time
	started := false
	for i, r := range records {
		if len(r.Object) > 0 {
			t.keys[i] = keyOf(r)
		}
		switch r.Type {
		case store.Types:
			for _, rt := range r.Types {
				t.types[rt.ID] = rt
			}
		case store.Gap:
			t.gaps = append(t.gaps, Gap{Resource: r.Resource, From: r.Since, To: r.Time})
		case store.Start:
			if started {
				t.gaps = append(t.gaps, Gap{From: prev, To: r.Time})
			}
			started = true
		}
		prev = r.Time
	}
	return t
}

func keyOf(r store.Record) Key {
	var o struct {
		Metadata struct {
			Namespace string `json:"namespace"`
			Name      string `json:"name"`
		} `json:"metadata"`
	}
	_ = json.Unmarshal(r.Object, &o)
	return Key{Resource: r.Resource, Namespace: o.Metadata.Namespace, Name: o.Metadata.Name}
}

// Types returns every resource the history has watched.
func (t *Timeline) Types() map[string]store.ResourceType {
	return t.types
}

// State is the cluster as the history knows it at one instant.
type State struct {
	At time.Time
	// Types holds every resource the history has watched, at any time.
	Types   map[string]store.ResourceType
	Objects map[Key]json.RawMessage
	// Sealed marks the objects still encrypted: Objects holds only their stub.
	Sealed map[Key]bool
	// Unknown lists the resources whose state at At the history cannot tell: not
	// recorded yet, or inside a gap.
	Unknown []string
}

// set records the version of an object at the instant being rebuilt.
func (s State) set(k Key, r store.Record) {
	s.Objects[k] = r.Object
	if len(r.Sealed) > 0 {
		s.Sealed[k] = true
	} else {
		delete(s.Sealed, k)
	}
}

// At rebuilds the state at an instant: the last complete keyframe of each resource,
// then every event after it, up to that instant.
func (t *Timeline) At(at time.Time) State {
	s := State{At: at, Types: t.types, Objects: map[Key]json.RawMessage{}, Sealed: map[Key]bool{}}
	known := map[string]bool{}
	pending := map[string][]int{}
	for i, r := range t.records {
		if r.Time.After(at) {
			break
		}
		switch r.Type {
		case store.Start:
			clear(known)
		case store.Snapshot:
			pending[r.Resource] = append(pending[r.Resource], i)
		case store.Keyframe:
			idx := pending[r.Resource]
			delete(pending, r.Resource)
			if len(idx) != r.Count {
				continue // cut short: not a complete state
			}
			maps.DeleteFunc(s.Objects, func(k Key, _ json.RawMessage) bool { return k.Resource == r.Resource })
			maps.DeleteFunc(s.Sealed, func(k Key, _ bool) bool { return k.Resource == r.Resource })
			for _, j := range idx {
				s.set(t.keys[j], t.records[j])
			}
			known[r.Resource] = true
		case store.Gap:
			delete(known, r.Resource)
		case store.Added, store.Modified:
			s.set(t.keys[i], r)
		case store.Deleted:
			delete(s.Objects, t.keys[i])
			delete(s.Sealed, t.keys[i])
		}
	}
	// A gap written after the instant can still cover it.
	for _, g := range t.gaps {
		if at.Before(g.From) || !at.Before(g.To) {
			continue
		}
		if g.Resource == "" {
			clear(known)
		} else {
			delete(known, g.Resource)
		}
	}
	for id := range s.Types {
		if !known[id] {
			s.Unknown = append(s.Unknown, id)
		}
	}
	slices.Sort(s.Unknown)
	return s
}

// Select returns the keys of the objects in a namespace, sorted. An empty namespace
// selects every object, cluster-scoped ones included.
func (s State) Select(namespace string) []Key {
	var keys []Key
	for k := range s.Objects {
		if namespace == "" || k.Namespace == namespace {
			keys = append(keys, k)
		}
	}
	slices.SortFunc(keys, compareKeys)
	return keys
}

// Change is an object that differs between two instants. Before or After is nil when
// the object did not exist then. Sealed means the object is encrypted: it changed, but
// Before and After only name it.
type Change struct {
	Key           Key
	Before, After json.RawMessage
	Sealed        bool
}

// Diff lists the objects of a namespace that differ between two states. It ignores
// what the cluster rewrites on its own: the status and the server-side metadata. An
// encrypted object counts as changed when its resourceVersion did.
func Diff(a, b State, namespace string) []Change {
	keys := append(a.Select(namespace), b.Select(namespace)...)
	slices.SortFunc(keys, compareKeys)
	keys = slices.Compact(keys)
	var changes []Change
	for _, k := range keys {
		ra, rb := a.Objects[k], b.Objects[k]
		if ra != nil && rb != nil && (a.Sealed[k] || b.Sealed[k]) {
			if !bytes.Equal(ra, rb) {
				changes = append(changes, Change{Key: k, Before: ra, After: rb, Sealed: true})
			}
			continue
		}
		before, after := Clean(ra, false), Clean(rb, false)
		if !bytes.Equal(before, after) {
			changes = append(changes, Change{Key: k, Before: before, After: after, Sealed: a.Sealed[k] || b.Sealed[k]})
		}
	}
	return changes
}

// Clean removes from an object what the API server maintains: managedFields,
// resourceVersion, generation and, unless keepStatus, the status.
func Clean(raw json.RawMessage, keepStatus bool) json.RawMessage {
	if raw == nil {
		return nil
	}
	var m map[string]any
	if json.Unmarshal(raw, &m) != nil {
		return raw
	}
	if !keepStatus {
		delete(m, "status")
	}
	if meta, ok := m["metadata"].(map[string]any); ok {
		delete(meta, "managedFields")
		delete(meta, "resourceVersion")
		delete(meta, "generation")
	}
	out, err := json.Marshal(m)
	if err != nil {
		return raw
	}
	return out
}

// Entry is one moment in the life of an object.
type Entry struct {
	Time time.Time
	// Type is ADDED, MODIFIED or DELETED for an event, SNAPSHOT when a keyframe shows
	// the object for the first time or changed, GAP when its history is unknown.
	Type    store.Type
	RV      string
	Changed []string
	Gap     Gap
	// Sealed means the object is encrypted: Changed cannot say what changed.
	Sealed bool
}

// History returns every moment in the life of an object, in time order.
func (t *Timeline) History(k Key) []Entry {
	var out []Entry
	var prev json.RawMessage
	for i, r := range t.records {
		if t.keys[i] != k {
			continue
		}
		switch r.Type {
		case store.Snapshot:
			// A later keyframe repeats what the events said, unless the object changed
			// during a gap.
			changed := ChangedPaths(prev, r.Object)
			if prev == nil || len(changed) > 0 {
				out = append(out, Entry{Time: r.Time, Type: r.Type, RV: r.RV, Changed: changed, Sealed: len(r.Sealed) > 0})
			}
		case store.Added, store.Modified, store.Deleted:
			e := Entry{Time: r.Time, Type: r.Type, RV: r.RV, Sealed: len(r.Sealed) > 0}
			if r.Type == store.Modified {
				e.Changed = ChangedPaths(prev, r.Object)
			}
			out = append(out, e)
		}
		prev = r.Object
		if r.Type == store.Deleted {
			prev = nil
		}
	}
	for _, g := range t.gaps {
		if g.Resource == "" || g.Resource == k.Resource {
			out = append(out, Entry{Time: g.From, Type: store.Gap, Gap: g})
		}
	}
	slices.SortStableFunc(out, func(a, b Entry) int { return a.Time.Compare(b.Time) })
	return out
}

// ChangedPaths lists the fields that differ between two versions of an object, such
// as spec.replicas, ignoring resourceVersion and managedFields. Lists count as one field.
func ChangedPaths(a, b json.RawMessage) []string {
	if a == nil || b == nil {
		return nil
	}
	fa, fb := map[string]string{}, map[string]string{}
	flatten("", decode(a), fa)
	flatten("", decode(b), fb)
	var paths []string
	for p, v := range fa {
		if fb[p] != v {
			paths = append(paths, p)
		}
	}
	for p := range fb {
		if _, ok := fa[p]; !ok {
			paths = append(paths, p)
		}
	}
	slices.Sort(paths)
	return paths
}

func decode(raw json.RawMessage) any {
	var v any
	_ = json.Unmarshal(raw, &v)
	return v
}

func flatten(prefix string, v any, out map[string]string) {
	if m, ok := v.(map[string]any); ok && len(m) > 0 {
		for k, x := range m {
			p := k
			if prefix != "" {
				p = prefix + "." + k
			}
			if p == "metadata.resourceVersion" || p == "metadata.managedFields" {
				continue
			}
			flatten(p, x, out)
		}
		return
	}
	j, _ := json.Marshal(v)
	out[prefix] = string(j)
}

// ResolveType finds a resource the way kubectl does: by plural name, kind, short name,
// or name.group. When several groups serve the name, the core group wins.
func ResolveType(types map[string]store.ResourceType, alias string) (store.ResourceType, error) {
	a := strings.ToLower(alias)
	var found []store.ResourceType
	for _, t := range types {
		names := append([]string{t.Name, strings.ToLower(t.Kind), t.Name + "." + t.Group}, t.ShortNames...)
		if slices.Contains(names, a) {
			found = append(found, t)
		}
	}
	slices.SortFunc(found, func(x, y store.ResourceType) int { return strings.Compare(x.ID, y.ID) })
	switch {
	case len(found) == 1:
		return found[0], nil
	case len(found) == 0:
		return store.ResourceType{}, fmt.Errorf("the history has no resource type %q", alias)
	}
	var choices []string
	for _, f := range found {
		if f.Group == "" {
			return f, nil
		}
		choices = append(choices, f.Name+"."+f.Group)
	}
	return store.ResourceType{}, fmt.Errorf("%q is ambiguous: use one of %s", alias, strings.Join(choices, ", "))
}
