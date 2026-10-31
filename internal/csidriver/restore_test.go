package csidriver

import (
	"context"
	"net"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
)

// volumeSnapshot returns the VolumeSnapshot shop/name of the claim data, with annotations.
func volumeSnapshot(name string, annotations map[string]string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "snapshot.storage.k8s.io/v1",
		"kind":       "VolumeSnapshot",
		"spec":       map[string]any{"source": map[string]any{"persistentVolumeClaimName": "data"}},
	}}
	u.SetNamespace("shop")
	u.SetName(name)
	u.SetAnnotations(annotations)
	return u
}

func fakeDynamic(objs ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{volumeSnapshots: "VolumeSnapshotList"}, objs...)
}

func TestRestoreOnlyAtAnInstantTheKeyframeRestores(t *testing.T) {
	earliest := time.Now().Add(-time.Hour).UTC()
	at := func(d time.Duration) string { return earliest.Add(d).Format(time.RFC3339Nano) }
	for _, c := range []struct {
		// at is the annotation of the claim, none when empty; from, the snapshot the
		// volume context names.
		name, at, snapshot, from string
		want                     codes.Code
	}{
		{"after the keyframe", at(time.Minute), "kf", "snap-1", codes.OK},
		{"at its earliest instant", at(0), "kf", "snap-1", codes.OK},
		{"before it", at(-time.Second), "kf", "", codes.InvalidArgument},
		{"in the future", at(2 * time.Hour), "kf", "", codes.InvalidArgument},
		{"from a snapshot that is no keyframe", at(time.Minute), "plain", "", codes.FailedPrecondition},
		{"the keyframe itself", "", "kf", "snap-1", codes.OK},
		{"a snapshot that is no keyframe itself", "", "plain", "", codes.OK},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := &wrapped{}
			d := relay(t, w)
			group := "snapshot.storage.k8s.io"
			var annotations map[string]string
			if c.at != "" {
				annotations = map[string]string{restoreAtKey: c.at}
			}
			d.kube = kubefake.NewClientset(&corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: "restored", Annotations: annotations},
				Spec: corev1.PersistentVolumeClaimSpec{
					DataSource: &corev1.TypedLocalObjectReference{APIGroup: &group, Kind: "VolumeSnapshot", Name: c.snapshot},
				},
			})
			d.dyn = fakeDynamic(
				volumeSnapshot("kf", map[string]string{earliestKey: earliest.Format(time.RFC3339Nano)}),
				volumeSnapshot("plain", nil))
			resp, err := d.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
				Name:               "pvc-2",
				VolumeCapabilities: []*csi.VolumeCapability{mountCapability(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)},
				Parameters:         map[string]string{pvcNameKey: "restored", pvcNamespaceKey: "shop"},
				VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{
					Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: "snap-1"},
				}},
			})
			if status.Code(err) != c.want {
				t.Fatalf("err %v, want %s", err, c.want)
			}
			if c.want != codes.OK {
				if w.created != nil {
					t.Error("the wrapped driver was asked for a volume")
				}
				return
			}
			vc := resp.GetVolume().GetVolumeContext()
			if vc[restoreFromKey] != c.from || vc[restoreAtKey] != c.at {
				t.Errorf("volume context %v, want snapshot %q and instant %q", vc, c.from, c.at)
			}
		})
	}
}

func TestCreateSnapshotNotesTheEarliestInstant(t *testing.T) {
	// The node plugin, with the agent of vol-1.
	state, err := os.MkdirTemp("", "kf")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(state) })
	node := newDriver(Config{StateDir: state}, nil)
	var pos atomic.Pointer[position]
	pos.Store(&position{Durable: 100, Next: 120})
	fakeAgent(t, node, "vol-1", &pos)
	srv := httptest.NewServer(node.controlHandler())
	t.Cleanup(srv.Close)
	host, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}

	// The controller, that finds it through the attachment of vol-1, past one left by a
	// volume deleted since.
	w := &wrapped{}
	d := relay(t, w)
	d.cfg.PluginNamespace, d.cfg.PluginSelector, d.cfg.ControlPort = "kube-system", "app=backreel-csi-node", port
	pv, gone := "pv-1", "pv-gone"
	d.kube = kubefake.NewClientset(
		&storagev1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Name: "va-0"},
			Spec: storagev1.VolumeAttachmentSpec{
				Attacher: "csi.backreel.dev", NodeName: "node-0",
				Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: &gone},
			},
			Status: storagev1.VolumeAttachmentStatus{Attached: true},
		},
		&storagev1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Name: "va-1"},
			Spec: storagev1.VolumeAttachmentSpec{
				Attacher: "csi.backreel.dev", NodeName: "node-1",
				Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: &pv},
			},
			Status: storagev1.VolumeAttachmentStatus{Attached: true},
		},
		&corev1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: pv},
			Spec: corev1.PersistentVolumeSpec{PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{Driver: "csi.backreel.dev", VolumeHandle: "vol-1"},
			}},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "kube-system", Name: "plugin", Labels: map[string]string{"app": "backreel-csi-node"}},
			Spec:       corev1.PodSpec{NodeName: "node-1"},
			Status:     corev1.PodStatus{PodIP: host},
		})
	d.dyn = fakeDynamic(volumeSnapshot("kf", nil))

	before := time.Now()
	_, err = d.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
		SourceVolumeId: "vol-1",
		Name:           "snapshot-uid",
		Parameters:     map[string]string{"k": "v", snapshotNameKey: "kf", snapshotNamespaceKey: "shop"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if p := w.snapshotted.GetParameters(); len(p) != 1 || p["k"] != "v" {
		t.Errorf("parameters relayed %v, want the metadata of the snapshotter kept from the wrapped driver", p)
	}
	vs, err := d.dyn.Resource(volumeSnapshots).Namespace("shop").Get(context.Background(), "kf", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	earliest, err := time.Parse(time.RFC3339Nano, vs.GetAnnotations()[earliestKey])
	if err != nil || earliest.Before(before) || earliest.After(time.Now()) {
		t.Errorf("earliest instant %v (%v), want one taken during the call", earliest, err)
	}
}
