// Package record watches every resource of a cluster through its API and writes each
// change to the history. It never reads etcd, so managed clusters work too.
package record

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"filippo.io/age"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"

	"github.com/Mbekenniche/backreel/internal/seal"
	"github.com/Mbekenniche/backreel/internal/store"
)

// Options tune a recording.
type Options struct {
	// KeyframeEvery is the interval between two complete states of each resource.
	KeyframeEvery time.Duration
	// SegmentEvery is the interval after which the current segment is closed, and so
	// readable. It bounds what a crash of the recorder loses.
	SegmentEvery time.Duration
	// Exclude lists the resources never recorded, as name or name.group.
	Exclude []string
	// StatusOnly lists the resources whose updates that change nothing but the status
	// are not recorded.
	StatusOnly []string
	// Recipients are the public keys the Secrets are encrypted for. Without any, the
	// Secrets are not recorded: they never reach the history in clear.
	Recipients []age.Recipient
}

var (
	// DefaultExclude leaves out what changes all the time and is never restored.
	DefaultExclude = []string{"events", "leases.coordination.k8s.io", "endpoints", "endpointslices.discovery.k8s.io"}
	// DefaultStatusOnly lists the resources whose status changes most often.
	DefaultStatusOnly = []string{"nodes", "pods"}
)

// retryDelay is the pause before a failed list or watch is tried again.
const retryDelay = 5 * time.Second

// Recorder writes the history of one cluster.
type Recorder struct {
	disc discovery.DiscoveryInterface
	dyn  dynamic.Interface
	w    *store.Writer
	opts Options
	log  *slog.Logger
}

// New prepares a recorder of the cluster cfg points to.
func New(cfg *rest.Config, w *store.Writer, opts Options, log *slog.Logger) (*Recorder, error) {
	disc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return nil, err
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	if len(opts.Recipients) == 0 && !matches(opts.Exclude, "secrets", "") {
		log.Warn("Secrets are not recorded: give a public key with --age-recipient to record them encrypted")
	}
	return &Recorder{disc: disc, dyn: dyn, w: w, opts: opts, log: log}, nil
}

// Run records until ctx is done, then closes the current segment. Resources created
// after it starts, such as a new CRD, wait for the next run.
func (r *Recorder) Run(ctx context.Context) error {
	types, err := r.discover()
	if err != nil {
		return err
	}
	if err := r.w.Write(store.Record{Type: store.Start}, store.Record{Type: store.Types, Types: types}); err != nil {
		return err
	}
	r.log.Info("watching", "resources", len(types))

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var wg sync.WaitGroup
	for _, t := range types {
		wg.Go(func() {
			if err := r.follow(ctx, t); err != nil {
				cancel(err)
			}
		})
	}
	tick := time.NewTicker(r.opts.SegmentEvery)
	defer tick.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case <-tick.C:
			if err := r.w.Rotate(); err != nil {
				cancel(err)
			}
		}
	}
	wg.Wait()
	err = r.w.Close()
	if cause := context.Cause(ctx); !errors.Is(cause, context.Canceled) {
		return cause
	}
	return err
}

// discover lists the resources to watch, in the preferred version of each group.
func (r *Recorder) discover() ([]store.ResourceType, error) {
	lists, err := r.disc.ServerPreferredResources()
	if err != nil {
		if !discovery.IsGroupDiscoveryFailedError(err) {
			return nil, err
		}
		r.log.Warn("some API groups are unavailable and will not be recorded", "err", err)
	}
	var types []store.ResourceType
	for _, l := range lists {
		gv, err := schema.ParseGroupVersion(l.GroupVersion)
		if err != nil {
			return nil, err
		}
		for _, res := range l.APIResources {
			if strings.Contains(res.Name, "/") ||
				!slices.Contains(res.Verbs, "list") || !slices.Contains(res.Verbs, "watch") ||
				matches(r.opts.Exclude, res.Name, gv.Group) ||
				(isSecrets(gv.Group, res.Name) && len(r.opts.Recipients) == 0) {
				continue
			}
			types = append(types, store.ResourceType{
				ID:         store.ResourceID(gv.Group, gv.Version, res.Name),
				Group:      gv.Group,
				Version:    gv.Version,
				Name:       res.Name,
				Kind:       res.Kind,
				Namespaced: res.Namespaced,
				ShortNames: res.ShortNames,
			})
		}
	}
	slices.SortFunc(types, func(a, b store.ResourceType) int { return strings.Compare(a.ID, b.ID) })
	return types, nil
}

// object is the last version of an object the recorder has seen.
type object struct {
	raw []byte
	rv  string
}

// resource is the recording of one resource.
type resource struct {
	r          *Recorder
	t          store.ResourceType
	client     dynamic.ResourceInterface
	log        *slog.Logger
	statusOnly bool
	sealed     bool

	state    map[string]object
	rv       string
	lastSeen time.Time
}

// follow records one resource: a keyframe from a complete list, then every event of a
// watch that resumes where it stopped. When the API server no longer has the events
// since the last one seen (410 Gone), it lists again and writes a gap first.
func (r *Recorder) follow(ctx context.Context, t store.ResourceType) error {
	res := &resource{
		r:          r,
		t:          t,
		client:     r.dyn.Resource(schema.GroupVersionResource{Group: t.Group, Version: t.Version, Resource: t.Name}),
		log:        r.log.With("resource", t.ID),
		statusOnly: matches(r.opts.StatusOnly, t.Name, t.Group),
		sealed:     isSecrets(t.Group, t.Name),
	}
	keyframes := time.NewTicker(r.opts.KeyframeEvery)
	defer keyframes.Stop()
	for ctx.Err() == nil {
		if res.rv == "" {
			if err := res.list(ctx); err != nil {
				if !errors.Is(err, errWrite) {
					res.log.Warn("list failed, retrying", "err", err)
					sleep(ctx, retryDelay)
					continue
				}
				return err
			}
		}
		w, err := res.client.Watch(ctx, metav1.ListOptions{ResourceVersion: res.rv, AllowWatchBookmarks: true})
		if err != nil {
			if expired(err) {
				res.rv = ""
			} else if ctx.Err() == nil {
				res.log.Warn("watch failed, retrying", "err", err)
				sleep(ctx, retryDelay)
			}
			continue
		}
		err = res.watch(ctx, w, keyframes.C)
		w.Stop()
		if err != nil {
			return err
		}
	}
	return nil
}

var errWrite = errors.New("write the history")

// write appends records to the history, the objects of a sealed resource encrypted.
func (res *resource) write(recs ...store.Record) error {
	if res.sealed {
		for i := range recs {
			if len(recs[i].Object) == 0 {
				continue
			}
			stub, sealed, err := seal.Seal(recs[i].Object, res.r.opts.Recipients)
			if err != nil {
				return errors.Join(errWrite, err)
			}
			recs[i].Object, recs[i].Sealed = stub, sealed
		}
	}
	if err := res.r.w.Write(recs...); err != nil {
		return errors.Join(errWrite, err)
	}
	return nil
}

// list replaces the state with a complete list and writes it as a keyframe. After the
// first time, the history since the last event seen is lost: it writes a gap first.
func (res *resource) list(ctx context.Context) error {
	state := map[string]object{}
	opts := metav1.ListOptions{Limit: 500}
	for {
		l, err := res.client.List(ctx, opts)
		if err != nil {
			return err
		}
		for i := range l.Items {
			u := &l.Items[i]
			raw, err := u.MarshalJSON()
			if err != nil {
				return err
			}
			state[u.GetNamespace()+"/"+u.GetName()] = object{raw: raw, rv: u.GetResourceVersion()}
		}
		if l.GetContinue() == "" {
			var recs []store.Record
			if res.state != nil {
				recs = append(recs, store.Record{Type: store.Gap, Resource: res.t.ID, Since: res.lastSeen})
				res.log.Warn("history lost, listed again", "since", res.lastSeen)
			}
			res.state, res.rv, res.lastSeen = state, l.GetResourceVersion(), time.Now()
			return res.write(append(recs, keyframe(res.t.ID, res.rv, res.state)...)...)
		}
		opts.Continue = l.GetContinue()
	}
}

// watch records the events of one watch until it ends. When the history since the last
// event seen is lost, it clears the resource version so that the caller lists again.
func (res *resource) watch(ctx context.Context, w watch.Interface, keyframes <-chan time.Time) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-keyframes:
			if err := res.write(keyframe(res.t.ID, res.rv, res.state)...); err != nil {
				return err
			}
		case ev, ok := <-w.ResultChan():
			if !ok {
				return nil
			}
			switch ev.Type {
			case watch.Bookmark:
				if u, ok := ev.Object.(*unstructured.Unstructured); ok {
					res.rv, res.lastSeen = u.GetResourceVersion(), time.Now()
				}
			case watch.Error:
				err := apierrors.FromObject(ev.Object)
				if expired(err) {
					res.rv = ""
				} else {
					res.log.Warn("watch error, resuming", "err", err)
				}
				return nil
			case watch.Added, watch.Modified, watch.Deleted:
				u, ok := ev.Object.(*unstructured.Unstructured)
				if !ok {
					continue
				}
				raw, err := u.MarshalJSON()
				if err != nil {
					return err
				}
				res.rv, res.lastSeen = u.GetResourceVersion(), time.Now()
				key := u.GetNamespace() + "/" + u.GetName()
				prev, had := res.state[key]
				if ev.Type == watch.Deleted {
					delete(res.state, key)
				} else {
					res.state[key] = object{raw: raw, rv: res.rv}
				}
				if ev.Type == watch.Modified && res.statusOnly && had && onlyStatusChanged(prev.raw, raw) {
					continue
				}
				if err := res.write(store.Record{Type: store.Type(ev.Type), Resource: res.t.ID, RV: res.rv, Object: raw}); err != nil {
					return err
				}
			}
		}
	}
}

// keyframe returns the complete state of one resource as snapshots and their keyframe.
func keyframe(id, rv string, state map[string]object) []store.Record {
	recs := make([]store.Record, 0, len(state)+1)
	for _, k := range slices.Sorted(maps.Keys(state)) {
		recs = append(recs, store.Record{Type: store.Snapshot, Resource: id, RV: state[k].rv, Object: state[k].raw})
	}
	return append(recs, store.Record{Type: store.Keyframe, Resource: id, RV: rv, Count: len(state)})
}

// onlyStatusChanged tells whether two versions of an object differ only in the status
// and in what the API server rewrites on every update.
func onlyStatusChanged(a, b []byte) bool {
	x, y := withoutStatus(a), withoutStatus(b)
	return x != nil && y != nil && reflect.DeepEqual(x, y)
}

func withoutStatus(raw []byte) map[string]any {
	var m map[string]any
	if json.Unmarshal(raw, &m) != nil {
		return nil
	}
	delete(m, "status")
	if meta, ok := m["metadata"].(map[string]any); ok {
		delete(meta, "resourceVersion")
		delete(meta, "managedFields")
	}
	return m
}

// matches tells whether a resource is in a list of names written as name or name.group.
func matches(list []string, name, group string) bool {
	for _, e := range list {
		if e == name || (group != "" && e == name+"."+group) {
			return true
		}
	}
	return false
}

// isSecrets tells whether a resource is the core Secrets, recorded only encrypted.
func isSecrets(group, name string) bool {
	return group == "" && name == "secrets"
}

// expired tells whether the API server no longer has the events asked for.
func expired(err error) bool {
	return apierrors.IsResourceExpired(err) || apierrors.IsGone(err)
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
