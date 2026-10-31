// Package restore brings a namespace back to the state the history knew at an instant.
// It recreates only the objects people create; their controllers rebuild the rest.
package restore

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/Mbekenniche/backreel/internal/store"
	"github.com/Mbekenniche/backreel/internal/timeline"
)

// fieldManager names backreel in the managedFields of what it writes.
const fieldManager = "backreel"

// Action says what a restore does to one object.
type Action string

const (
	Create    Action = "create"
	Update    Action = "update"
	Unchanged Action = "unchanged"
	// Keep and Delete apply to an object that exists now but did not at the instant.
	Keep   Action = "keep"
	Delete Action = "delete"
)

// Step is one object of the plan.
type Step struct {
	Key     timeline.Key
	Kind    string
	GVR     schema.GroupVersionResource
	Action  Action
	Desired *unstructured.Unstructured // nil for Keep and Delete
	Live    *unstructured.Unstructured // nil for Create
	Note    string
}

// Plan is what a restore will do, computed before anything changes.
type Plan struct {
	Namespace string
	At        time.Time
	Steps     []Step
	// Owned counts, by kind, the objects of the instant that their controllers rebuild.
	Owned map[string]int
	// Unknown lists the namespaced resources whose state at the instant is unknown:
	// their objects are left as they are.
	Unknown []string
	// GitOps lists the objects Argo CD or Flux manage: they may put them back.
	GitOps []timeline.Key
}

// Build compares the namespace at the instant of s with the live cluster. With prune,
// the objects created since then are deleted; without it, they are kept.
func Build(ctx context.Context, dyn dynamic.Interface, s timeline.State, namespace string, prune bool) (*Plan, error) {
	p := &Plan{Namespace: namespace, At: s.At, Owned: map[string]int{}}
	unknown := map[string]bool{}
	for _, id := range s.Unknown {
		unknown[id] = true
		if s.Types[id].Namespaced {
			p.Unknown = append(p.Unknown, id)
		}
	}
	nsKey := timeline.Key{Resource: "v1/namespaces", Name: namespace}
	if unknown[nsKey.Resource] {
		return nil, fmt.Errorf("the history does not know the namespaces at that instant")
	}
	if _, ok := s.Objects[nsKey]; !ok {
		return nil, fmt.Errorf("namespace %s did not exist at that instant", namespace)
	}
	var sealed []string
	for _, k := range s.Select(namespace) {
		if s.Sealed[k] && !unknown[k.Resource] {
			sealed = append(sealed, k.Name)
		}
	}
	if len(sealed) > 0 {
		return nil, fmt.Errorf("%d object(s) are encrypted in the history (%s): give the private key with --age-identity",
			len(sealed), strings.Join(sealed, ", "))
	}

	desired := map[timeline.Key]bool{}
	for _, k := range append([]timeline.Key{nsKey}, s.Select(namespace)...) {
		t, ok := s.Types[k.Resource]
		if !ok || unknown[k.Resource] || builtIn(k) {
			continue
		}
		u := &unstructured.Unstructured{}
		if err := u.UnmarshalJSON(s.Objects[k]); err != nil {
			return nil, fmt.Errorf("%s %s: %w", t.Kind, k.Name, err)
		}
		if metav1.GetControllerOf(u) != nil {
			p.Owned[t.Kind]++
			continue
		}
		desired[k] = true
		if managedByGitOps(u) {
			p.GitOps = append(p.GitOps, k)
		}
		st := Step{Key: k, Kind: t.Kind, GVR: gvr(t), Desired: Prepare(u, t.Kind), Action: Create}
		live, err := dyn.Resource(st.GVR).Namespace(k.Namespace).Get(ctx, k.Name, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err):
		case err != nil:
			return nil, fmt.Errorf("read %s %s: %w", t.Kind, k.Name, err)
		case k == nsKey && live.GetDeletionTimestamp() != nil:
			return nil, fmt.Errorf("namespace %s is being deleted: wait until it is gone", namespace)
		default:
			st.Live, st.Action = live, Update
			if same(st.Desired, Prepare(live, t.Kind)) {
				st.Action = Unchanged
			}
		}
		if t.Kind == "PersistentVolumeClaim" && st.Action == Create {
			st.Note = "created empty: volume data is not restored yet"
		}
		p.Steps = append(p.Steps, st)
	}

	// The objects that exist now but did not at the instant.
	for id, t := range s.Types {
		if !t.Namespaced || unknown[id] {
			continue
		}
		l, err := dyn.Resource(gvr(t)).Namespace(namespace).List(ctx, metav1.ListOptions{})
		if apierrors.IsNotFound(err) || apierrors.IsMethodNotSupported(err) {
			continue // no longer served
		}
		if err != nil {
			return nil, fmt.Errorf("list %s: %w", t.Name, err)
		}
		for i := range l.Items {
			live := &l.Items[i]
			k := timeline.Key{Resource: id, Namespace: namespace, Name: live.GetName()}
			if desired[k] || builtIn(k) || metav1.GetControllerOf(live) != nil {
				continue
			}
			st := Step{Key: k, Kind: t.Kind, GVR: gvr(t), Live: live, Action: Keep}
			if prune {
				st.Action = Delete
			}
			p.Steps = append(p.Steps, st)
		}
	}
	slices.SortFunc(p.Steps, compareSteps)
	slices.Sort(p.Unknown)
	return p, nil
}

// Changes counts the steps that write to the cluster.
func (p *Plan) Changes() int {
	n := 0
	for _, st := range p.Steps {
		if st.Action == Create || st.Action == Update || st.Action == Delete {
			n++
		}
	}
	return n
}

// NewNamespace tells whether the restore creates the namespace itself.
func (p *Plan) NewNamespace() bool {
	return len(p.Steps) > 0 && p.Steps[0].Kind == "Namespace" && p.Steps[0].Action == Create
}

// Apply carries out the plan in order. With dryRun, the API server checks each change
// without storing it; objects of a namespace the restore creates cannot be checked that
// way and are skipped. Apply goes on after a failure and returns every failure.
func (p *Plan) Apply(ctx context.Context, dyn dynamic.Interface, dryRun bool, report func(Step, error)) error {
	var opts []string
	if dryRun {
		opts = []string{metav1.DryRunAll}
	}
	var errs []error
	for _, st := range p.Steps {
		if dryRun && p.NewNamespace() && st.Kind != "Namespace" {
			continue
		}
		c := dyn.Resource(st.GVR).Namespace(st.Key.Namespace)
		var err error
		switch st.Action {
		case Create:
			_, err = c.Create(ctx, st.Desired, metav1.CreateOptions{DryRun: opts, FieldManager: fieldManager})
		case Update:
			u := st.Desired.DeepCopy()
			u.SetResourceVersion(st.Live.GetResourceVersion())
			_, err = c.Update(ctx, u, metav1.UpdateOptions{DryRun: opts, FieldManager: fieldManager})
		case Delete:
			err = c.Delete(ctx, st.Key.Name, metav1.DeleteOptions{DryRun: opts})
		default:
			continue
		}
		if report != nil {
			report(st, err)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("%s %s %s: %w", st.Action, st.Kind, st.Key.Name, err))
		}
	}
	return errors.Join(errs...)
}

// Prepare turns an object into what a restore writes: without what the API server and
// the controllers maintain, nor what binds it to the cluster it came from.
func Prepare(in *unstructured.Unstructured, kind string) *unstructured.Unstructured {
	u := in.DeepCopy()
	for _, f := range []string{"uid", "resourceVersion", "creationTimestamp", "generation", "managedFields",
		"selfLink", "deletionTimestamp", "deletionGracePeriodSeconds", "ownerReferences"} {
		unstructured.RemoveNestedField(u.Object, "metadata", f)
	}
	unstructured.RemoveNestedField(u.Object, "status")
	switch kind {
	case "Deployment":
		removeAnnotations(u, "deployment.kubernetes.io/revision")
	case "Service":
		// A new Service gets a new address, unless it is headless.
		if ip, _, _ := unstructured.NestedString(u.Object, "spec", "clusterIP"); ip != "None" {
			unstructured.RemoveNestedField(u.Object, "spec", "clusterIP")
			unstructured.RemoveNestedField(u.Object, "spec", "clusterIPs")
		}
	case "Pod":
		unstructured.RemoveNestedField(u.Object, "spec", "nodeName")
	case "PersistentVolumeClaim":
		unstructured.RemoveNestedField(u.Object, "spec", "volumeName")
		removeAnnotations(u, "pv.kubernetes.io/bind-completed", "pv.kubernetes.io/bound-by-controller",
			"volume.beta.kubernetes.io/storage-provisioner", "volume.kubernetes.io/storage-provisioner",
			"volume.kubernetes.io/selected-node")
	}
	return u
}

func removeAnnotations(u *unstructured.Unstructured, keys ...string) {
	a := u.GetAnnotations()
	for _, k := range keys {
		delete(a, k)
	}
	if len(a) == 0 {
		a = nil
	}
	u.SetAnnotations(a)
}

func same(a, b *unstructured.Unstructured) bool {
	x, err1 := json.Marshal(a.Object)
	y, err2 := json.Marshal(b.Object)
	return err1 == nil && err2 == nil && bytes.Equal(x, y)
}

// builtIn tells whether the cluster creates the object in every namespace by itself.
func builtIn(k timeline.Key) bool {
	return (k.Resource == "v1/configmaps" && k.Name == "kube-root-ca.crt") ||
		(k.Resource == "v1/serviceaccounts" && k.Name == "default")
}

// managedByGitOps tells whether Argo CD or Flux tracks the object.
func managedByGitOps(u *unstructured.Unstructured) bool {
	for k := range u.GetLabels() {
		if k == "argocd.argoproj.io/instance" || strings.HasPrefix(k, "kustomize.toolkit.fluxcd.io/") ||
			strings.HasPrefix(k, "helm.toolkit.fluxcd.io/") {
			return true
		}
	}
	_, ok := u.GetAnnotations()["argocd.argoproj.io/tracking-id"]
	return ok
}

func gvr(t store.ResourceType) schema.GroupVersionResource {
	return schema.GroupVersionResource{Group: t.Group, Version: t.Version, Resource: t.Name}
}

// order is the order of creation: what other objects refer to comes first. Kinds not
// listed, custom resources among them, come last.
var order = []string{
	"Namespace",
	"ServiceAccount", "Secret", "ConfigMap", "Role", "RoleBinding", "LimitRange", "ResourceQuota", "NetworkPolicy",
	"PersistentVolumeClaim",
	"Service",
	"Deployment", "StatefulSet", "DaemonSet", "ReplicaSet", "Job", "CronJob", "Pod",
	"Ingress", "HorizontalPodAutoscaler", "PodDisruptionBudget",
}

func rank(kind string) int {
	if i := slices.Index(order, kind); i >= 0 {
		return i
	}
	return len(order)
}

// compareSteps puts creations and updates in the order of creation, then deletions in
// the reverse order.
func compareSteps(a, b Step) int {
	da, db := a.Action == Delete, b.Action == Delete
	if da != db {
		if da {
			return 1
		}
		return -1
	}
	r := cmp.Compare(rank(a.Kind), rank(b.Kind))
	if da {
		r = -r
	}
	return cmp.Or(r, strings.Compare(a.Key.Resource, b.Key.Resource), strings.Compare(a.Key.Name, b.Key.Name))
}
