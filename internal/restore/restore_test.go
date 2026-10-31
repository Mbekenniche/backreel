package restore

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/Mbekenniche/backreel/internal/store"
	"github.com/Mbekenniche/backreel/internal/timeline"
)

var (
	nsGVR     = schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}
	cmGVR     = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	deployGVR = schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	rsGVR     = schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "replicasets"}

	types = map[string]store.ResourceType{
		"v1/namespaces":       {ID: "v1/namespaces", Version: "v1", Name: "namespaces", Kind: "Namespace"},
		"v1/configmaps":       {ID: "v1/configmaps", Version: "v1", Name: "configmaps", Kind: "ConfigMap", Namespaced: true},
		"apps/v1/deployments": {ID: "apps/v1/deployments", Group: "apps", Version: "v1", Name: "deployments", Kind: "Deployment", Namespaced: true},
		"apps/v1/replicasets": {ID: "apps/v1/replicasets", Group: "apps", Version: "v1", Name: "replicasets", Kind: "ReplicaSet", Namespaced: true},
	}
)

func object(apiVersion, kind, ns, name, uid string, fields map[string]any) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{"apiVersion": apiVersion, "kind": kind}}
	for k, v := range fields {
		u.Object[k] = v
	}
	u.SetNamespace(ns)
	u.SetName(name)
	u.SetUID(k8stypes.UID(uid))
	u.SetResourceVersion(uid + "-rv")
	return u
}

func namespace(uid string) *unstructured.Unstructured {
	return object("v1", "Namespace", "", "shop", uid, map[string]any{
		"spec": map[string]any{"finalizers": []any{"kubernetes"}}, "status": map[string]any{"phase": "Active"},
	})
}

func configMap(name, uid, level string) *unstructured.Unstructured {
	return object("v1", "ConfigMap", "shop", name, uid, map[string]any{"data": map[string]any{"LOG_LEVEL": level}})
}

func deployment(uid string, replicas int64) *unstructured.Unstructured {
	u := object("apps/v1", "Deployment", "shop", "api", uid, map[string]any{
		"spec":   map[string]any{"replicas": replicas},
		"status": map[string]any{"replicas": replicas},
	})
	u.SetAnnotations(map[string]string{"deployment.kubernetes.io/revision": "1"})
	return u
}

func replicaSet(uid, owner string) *unstructured.Unstructured {
	u := object("apps/v1", "ReplicaSet", "shop", "api-1", uid, nil)
	yes := true
	u.SetOwnerReferences([]metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: "api", UID: k8stypes.UID(owner), Controller: &yes}})
	return u
}

// then: the namespace holds api-config, the Deployment api with 1 replica and its
// ReplicaSet. Now: api-config is gone, api runs 3 replicas, new-one appeared.
func then() timeline.State {
	s := timeline.State{At: time.Date(2026, 10, 31, 14, 0, 0, 0, time.UTC), Types: types, Objects: map[timeline.Key]json.RawMessage{}}
	for id, u := range map[string]*unstructured.Unstructured{
		"v1/namespaces":       namespace("ns-then"),
		"v1/configmaps":       configMap("api-config", "cm-then", "info"),
		"apps/v1/deployments": deployment("deploy-1", 1),
		"apps/v1/replicasets": replicaSet("rs-1", "deploy-1"),
	} {
		raw, _ := u.MarshalJSON()
		s.Objects[timeline.Key{Resource: id, Namespace: u.GetNamespace(), Name: u.GetName()}] = raw
	}
	root := configMap("kube-root-ca.crt", "root-then", "")
	raw, _ := root.MarshalJSON()
	s.Objects[timeline.Key{Resource: "v1/configmaps", Namespace: "shop", Name: "kube-root-ca.crt"}] = raw
	return s
}

func cluster() *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{nsGVR: "NamespaceList", cmGVR: "ConfigMapList", deployGVR: "DeploymentList", rsGVR: "ReplicaSetList"},
		namespace("ns-now"),
		deployment("deploy-1", 3),
		replicaSet("rs-1", "deploy-1"),
		configMap("new-one", "cm-new", "debug"),
		configMap("kube-root-ca.crt", "root-now", ""),
	)
}

func steps(p *Plan) []string {
	var out []string
	for _, st := range p.Steps {
		out = append(out, fmt.Sprintf("%s %s %s", st.Action, st.Kind, st.Key.Name))
	}
	return out
}

func TestBuild(t *testing.T) {
	p, err := Build(context.Background(), cluster(), then(), "shop", false)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"unchanged Namespace shop",
		"create ConfigMap api-config",
		"keep ConfigMap new-one",
		"update Deployment api",
	}
	if got := steps(p); !slices.Equal(got, want) {
		t.Errorf("plan:\n got %q\nwant %q", got, want)
	}
	if p.Owned["ReplicaSet"] != 1 {
		t.Errorf("owned = %v, want the ReplicaSet left to its controller", p.Owned)
	}
	if p.Changes() != 2 {
		t.Errorf("changes = %d, want 2", p.Changes())
	}
}

func TestBuildPrunesLast(t *testing.T) {
	p, err := Build(context.Background(), cluster(), then(), "shop", true)
	if err != nil {
		t.Fatal(err)
	}
	if last := steps(p)[len(p.Steps)-1]; last != "delete ConfigMap new-one" {
		t.Errorf("last step = %q, want the deletion", last)
	}
}

func TestApply(t *testing.T) {
	ctx := context.Background()
	dyn := cluster()
	p, err := Build(ctx, dyn, then(), "shop", true)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Apply(ctx, dyn, false, nil); err != nil {
		t.Fatal(err)
	}
	cm, err := dyn.Resource(cmGVR).Namespace("shop").Get(ctx, "api-config", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("api-config not restored: %v", err)
	}
	if level, _, _ := unstructured.NestedString(cm.Object, "data", "LOG_LEVEL"); level != "info" || cm.GetUID() == "cm-then" {
		t.Errorf("api-config restored with LOG_LEVEL %q and uid %q", level, cm.GetUID())
	}
	d, err := dyn.Resource(deployGVR).Namespace("shop").Get(ctx, "api", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if r, _, _ := unstructured.NestedInt64(d.Object, "spec", "replicas"); r != 1 {
		t.Errorf("replicas = %d, want 1", r)
	}
	if _, err := dyn.Resource(cmGVR).Namespace("shop").Get(ctx, "new-one", metav1.GetOptions{}); err == nil {
		t.Error("new-one survived --prune")
	}
}

func TestBuildRefusesAnUnknownNamespace(t *testing.T) {
	s := then()
	if _, err := Build(context.Background(), cluster(), s, "elsewhere", false); err == nil {
		t.Error("a namespace that did not exist must be refused")
	}
	s.Unknown = []string{"v1/namespaces"}
	if _, err := Build(context.Background(), cluster(), s, "shop", false); err == nil {
		t.Error("an unknown state of the namespaces must be refused")
	}
}

func TestPrepare(t *testing.T) {
	svc := object("v1", "Service", "shop", "web", "svc-1", map[string]any{
		"spec": map[string]any{"clusterIP": "10.0.0.7", "clusterIPs": []any{"10.0.0.7"}, "ports": []any{}},
	})
	got := Prepare(svc, "Service")
	if _, found, _ := unstructured.NestedString(got.Object, "spec", "clusterIP"); found {
		t.Error("a Service keeps its old address")
	}
	if got.GetUID() != "" || got.GetResourceVersion() != "" {
		t.Error("uid and resourceVersion must go")
	}
	if svc.GetUID() == "" {
		t.Error("Prepare changed its input")
	}

	headless := object("v1", "Service", "shop", "db", "svc-2", map[string]any{"spec": map[string]any{"clusterIP": "None"}})
	if ip, _, _ := unstructured.NestedString(Prepare(headless, "Service").Object, "spec", "clusterIP"); ip != "None" {
		t.Error("a headless Service must stay headless")
	}

	d := Prepare(deployment("deploy-1", 2), "Deployment")
	if d.GetAnnotations() != nil {
		t.Errorf("annotations = %v, want none", d.GetAnnotations())
	}
	if _, found, _ := unstructured.NestedMap(d.Object, "status"); found {
		t.Error("the status must go")
	}
}

func TestBuildRefusesSealedObjects(t *testing.T) {
	s := then()
	s.Types = maps.Clone(types)
	s.Types["v1/secrets"] = store.ResourceType{ID: "v1/secrets", Version: "v1", Name: "secrets", Kind: "Secret", Namespaced: true}
	k := timeline.Key{Resource: "v1/secrets", Namespace: "shop", Name: "db"}
	s.Objects[k] = json.RawMessage(`{"apiVersion":"v1","kind":"Secret","metadata":{"namespace":"shop","name":"db"}}`)
	s.Sealed = map[timeline.Key]bool{k: true}
	_, err := Build(context.Background(), cluster(), s, "shop", false)
	if err == nil || !strings.Contains(err.Error(), "--age-identity") {
		t.Errorf("Build = %v, want a refusal that asks for the key", err)
	}
}
