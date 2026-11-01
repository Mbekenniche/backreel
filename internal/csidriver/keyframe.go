package csidriver

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// A keyframe is a snapshot of the wrapped driver that the replay of a volume starts from.
// It holds every write of the journal before Lo, and none from Upto on, so it serves
// every consistent point (FLUSH) from Upto on: replay the writes from Lo to that point.
//
// Lo comes from the agent before the snapshot is cut: every write before it is then
// durable on the backing device. Upto is the next sequence number once the snapshot is
// cut. The controller asks the node that serves the volume for both, around the call
// that cuts the snapshot.
type keyframe struct {
	Volume string `json:"volume"`
	// Name is the one the CO gave the snapshot, the same across the retries of a call.
	Name     string    `json:"name"`
	Snapshot string    `json:"snapshot"`
	Lo       uint64    `json:"lo"`
	Upto     uint64    `json:"upto"`
	Created  time.Time `json:"created"`
	// Earliest is taken before Upto: a record from Upto on is stamped after it, so the
	// keyframe restores no instant before it.
	Earliest time.Time `json:"earliest"`
}

const (
	// earliestKey is the annotation of a VolumeSnapshot that is a keyframe: the earliest
	// instant a claim made from it can restore its volume at.
	earliestKey = "backreel.dev/earliest-instant"
	// keyframeLoKey and keyframeUptoKey keep Lo and Upto of a keyframe in the cluster.
	keyframeLoKey   = "backreel.dev/keyframe-lo"
	keyframeUptoKey = "backreel.dev/keyframe-upto"
	// The metadata the snapshotter adds to the parameters, with --extra-create-metadata.
	snapshotNameKey      = "csi.storage.k8s.io/volumesnapshot/name"
	snapshotNamespaceKey = "csi.storage.k8s.io/volumesnapshot/namespace"
)

var volumeSnapshots = schema.GroupVersionResource{Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshots"}

// position is how far the disk of a volume is durable, as its agent tells it.
type position struct {
	Durable uint64 `json:"durable"`
	Next    uint64 `json:"next"`
}

func (p paths) control() string   { return filepath.Join(p.state, "control.sock") }
func (p paths) keyframes() string { return filepath.Join(p.state, "keyframes") }

// position asks the agent of a volume how far its disk is durable.
func (d *Driver) position(volume string) (position, error) {
	p, err := d.paths(volume)
	if err != nil {
		return position{}, err
	}
	conn, err := net.DialTimeout("unix", p.control(), 5*time.Second)
	if err != nil {
		return position{}, fmt.Errorf("the agent of %s: %w", volume, err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	var pos position
	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err == nil {
		err = json.Unmarshal(line, &pos)
	}
	return pos, err
}

// controlHandler answers the controller, on the node.
func (d *Driver) controlHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /volumes/{volume}/keyframes/{name}/begin", d.beginKeyframe)
	mux.HandleFunc("POST /volumes/{volume}/keyframes/{name}/end", d.endKeyframe)
	return mux
}

// keyframePaths returns where the node keeps the keyframe name of a volume: begun, then
// done.
func (d *Driver) keyframePaths(volume, name string) (begun, done string, err error) {
	p, err := d.paths(volume)
	if err != nil {
		return "", "", err
	}
	n := url.PathEscape(name)
	if name == "" || n == "." || n == ".." {
		return "", "", fmt.Errorf("keyframe name %q", name)
	}
	return filepath.Join(p.keyframes(), n+".begun"), filepath.Join(p.keyframes(), n+".json"), nil
}

// beginKeyframe notes Lo before the snapshot is cut. Only the first call of a name does:
// when the CO calls again, the snapshot may have been cut already, before a Lo taken now.
// So the body may name the Lo the cluster keeps of a call made on another node.
func (d *Driver) beginKeyframe(w http.ResponseWriter, r *http.Request) {
	volume, name := r.PathValue("volume"), r.PathValue("name")
	begun, done, err := d.keyframePaths(volume, name)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var kept keyframe
	_ = json.NewDecoder(r.Body).Decode(&kept)
	defer d.lock(volume)()
	var k keyframe
	if readJSON(done, &k) == nil || readJSON(begun, &k) == nil {
		writeJSON(w, k)
		return
	}
	k = keyframe{Volume: volume, Name: name, Lo: kept.Lo}
	if k.Lo == 0 {
		pos, err := d.position(volume)
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		if pos.Durable == 0 {
			http.Error(w, "nothing is known durable on the disk yet", http.StatusServiceUnavailable)
			return
		}
		k.Lo = pos.Durable
	}
	if err := saveJSON(begun, k); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	slog.Info("keyframe begun", "volume", volume, "name", name, "lo", k.Lo)
	writeJSON(w, k)
}

// endKeyframe notes Upto once the snapshot is cut, and keeps the keyframe, which the
// shipper sends to the bucket. The body names the snapshot, and Upto and Earliest when
// the cluster keeps them from a call made on another node.
func (d *Driver) endKeyframe(w http.ResponseWriter, r *http.Request) {
	volume, name := r.PathValue("volume"), r.PathValue("name")
	begun, done, err := d.keyframePaths(volume, name)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var cut keyframe
	if err := json.NewDecoder(r.Body).Decode(&cut); err != nil || cut.Snapshot == "" {
		http.Error(w, "the body names no snapshot", http.StatusBadRequest)
		return
	}
	defer d.lock(volume)()
	var k keyframe
	if readJSON(done, &k) == nil {
		writeJSON(w, k)
		return
	}
	if err := readJSON(begun, &k); err != nil {
		http.Error(w, "keyframe not begun: "+err.Error(), http.StatusConflict)
		return
	}
	k.Snapshot, k.Created, k.Upto, k.Earliest = cut.Snapshot, cut.Created, cut.Upto, cut.Earliest
	if k.Upto == 0 || k.Earliest.IsZero() {
		earliest := time.Now().UTC()
		pos, err := d.position(volume)
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		k.Upto, k.Earliest = pos.Next, earliest
	}
	if err := saveJSON(done, k); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	_ = os.Remove(begun)
	slog.Info("keyframe", "volume", volume, "name", name, "snapshot", k.Snapshot, "lo", k.Lo, "upto", k.Upto)
	writeJSON(w, k)
}

// CreateSnapshot has the wrapped driver snapshot its block device. When the volume is
// attached, the node that serves it notes the snapshot as a keyframe, and its
// VolumeSnapshot keeps it, with the earliest instant it restores at; a volume attached
// nowhere is not written to, and its snapshot is not a keyframe.
func (d *Driver) CreateSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	volume, name := req.GetSourceVolumeId(), req.GetName()
	md := metadata(req.GetParameters())
	var kp *keep
	if vsName := md[snapshotNameKey]; vsName != "" && d.dyn != nil {
		kp = d.keepOnSnapshot(md[snapshotNamespaceKey], vsName)
	} else {
		slog.Warn("snapshot of no known VolumeSnapshot: start the snapshotter with --extra-create-metadata",
			"volume", volume, "name", name)
	}
	var resp *csi.CreateSnapshotResponse
	_, ok, err := d.bracket(ctx, volume, name, kp, func() (keyframe, error) {
		var err error
		if resp, err = d.controller.CreateSnapshot(ctx, req); err != nil {
			return keyframe{}, err
		}
		s := resp.GetSnapshot()
		return keyframe{Snapshot: s.GetSnapshotId(), Created: s.GetCreationTime().AsTime()}, nil
	})
	if err != nil {
		return nil, err
	}
	if !ok {
		slog.Warn("snapshot of a volume attached nowhere: not a keyframe", "volume", volume, "name", name)
	}
	return resp, nil
}

// bracket has cut copy the disk of a volume, between the halves of a keyframe of it that
// the node serving the volume notes under name: Lo before the copy, Upto after. The name
// is the one the CO gives the copy, the same across the retries of a call, and the
// wrapped driver answers a retry with the same copy. Returns false when the volume is
// attached nowhere: nothing writes to it, and the copy is exact.
//
// The cluster keeps the halves too, in kp when not nil: Lo before the copy is cut. The
// node may be gone before it ships the keyframe, and the CO call again with the volume
// served by another: a Lo taken there after the copy was cut would be wrong.
func (d *Driver) bracket(ctx context.Context, volume, name string, kp *keep, cut func() (keyframe, error)) (keyframe, bool, error) {
	node := ""
	if d.kube != nil {
		var err error
		if node, err = d.pluginOf(ctx, volume); err != nil {
			return keyframe{}, false, status.Errorf(codes.Unavailable, "find the node of %s: %v", volume, err)
		}
	}
	if node == "" {
		_, err := cut()
		return keyframe{}, false, err
	}
	var kept keyframe
	if kp != nil {
		a, err := kp.annotations(ctx)
		if err != nil {
			return keyframe{}, false, status.Errorf(codes.Unavailable, "read the keyframe kept of %s: %v", volume, err)
		}
		kept = keptKeyframe(a)
	}
	base := fmt.Sprintf("http://%s/volumes/%s/keyframes/%s/", node, url.PathEscape(volume), url.PathEscape(name))
	begun, err := callNode(ctx, base+"begin", keyframe{Lo: kept.Lo})
	if err != nil {
		return keyframe{}, false, status.Errorf(codes.Unavailable, "begin the keyframe of %s: %v", volume, err)
	}
	if kp != nil && kept.Lo != begun.Lo {
		if err := kp.annotate(ctx, map[string]string{keyframeLoKey: strconv.FormatUint(begun.Lo, 10)}); err != nil {
			return keyframe{}, false, status.Errorf(codes.Unavailable, "keep the keyframe of %s: %v", volume, err)
		}
	}
	c, err := cut()
	if err != nil {
		return keyframe{}, false, err
	}
	c.Upto, c.Earliest = kept.Upto, kept.Earliest
	k, err := callNode(ctx, base+"end", c)
	if err != nil {
		// The CO calls again, the wrapped driver answers with the same copy.
		return keyframe{}, false, status.Errorf(codes.Unavailable, "end the keyframe of %s: %v", volume, err)
	}
	if kp != nil && (kept.Upto != k.Upto || !kept.Earliest.Equal(k.Earliest)) {
		if err := kp.annotate(ctx, map[string]string{
			keyframeUptoKey: strconv.FormatUint(k.Upto, 10),
			earliestKey:     k.Earliest.UTC().Format(time.RFC3339Nano),
		}); err != nil {
			return keyframe{}, false, status.Errorf(codes.Unavailable, "keep the keyframe of %s: %v", volume, err)
		}
	}
	return k, true, nil
}

// keep is where the cluster keeps the halves of a keyframe: the annotations of the object
// its copy is made for.
type keep struct {
	annotations func(context.Context) (map[string]string, error)
	annotate    func(context.Context, map[string]string) error
}

// keptKeyframe reads what annotations keep of a keyframe: zero for what they do not.
func keptKeyframe(a map[string]string) keyframe {
	var k keyframe
	k.Lo, _ = strconv.ParseUint(a[keyframeLoKey], 10, 64)
	k.Upto, _ = strconv.ParseUint(a[keyframeUptoKey], 10, 64)
	k.Earliest, _ = time.Parse(time.RFC3339Nano, a[earliestKey])
	return k
}

func annotationsPatch(a map[string]string) ([]byte, error) {
	return json.Marshal(map[string]any{"metadata": map[string]any{"annotations": a}})
}

// keepOnSnapshot keeps a keyframe on its VolumeSnapshot.
func (d *Driver) keepOnSnapshot(namespace, name string) *keep {
	r := d.dyn.Resource(volumeSnapshots).Namespace(namespace)
	return &keep{
		annotations: func(ctx context.Context) (map[string]string, error) {
			u, err := r.Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				return nil, err
			}
			return u.GetAnnotations(), nil
		},
		annotate: func(ctx context.Context, a map[string]string) error {
			patch, err := annotationsPatch(a)
			if err == nil {
				_, err = r.Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{})
			}
			return err
		},
	}
}

// keepOnClaim keeps a keyframe on the claim of the clone it is copied for.
func (d *Driver) keepOnClaim(namespace, name string) *keep {
	c := d.kube.CoreV1().PersistentVolumeClaims(namespace)
	return &keep{
		annotations: func(ctx context.Context) (map[string]string, error) {
			pvc, err := c.Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				return nil, err
			}
			return pvc.Annotations, nil
		},
		annotate: func(ctx context.Context, a map[string]string) error {
			patch, err := annotationsPatch(a)
			if err == nil {
				_, err = c.Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{})
			}
			return err
		},
	}
}

// pluginOf returns the address of the control endpoint of the node plugin that serves
// the volume, or "" when the volume is attached nowhere.
func (d *Driver) pluginOf(ctx context.Context, volume string) (string, error) {
	// The persistent volume first: an attachment may outlive its own.
	pvs, err := d.kube.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", err
	}
	pv := ""
	for _, p := range pvs.Items {
		if c := p.Spec.CSI; c != nil && c.Driver == d.cfg.Name && c.VolumeHandle == volume {
			pv = p.Name
			break
		}
	}
	if pv == "" {
		return "", nil
	}
	vas, err := d.kube.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", err
	}
	node := ""
	for _, va := range vas.Items {
		src := va.Spec.Source.PersistentVolumeName
		if va.Spec.Attacher == d.cfg.Name && va.Status.Attached && src != nil && *src == pv {
			node = va.Spec.NodeName
			break
		}
	}
	if node == "" {
		return "", nil
	}
	pods, err := d.kube.CoreV1().Pods(d.cfg.PluginNamespace).List(ctx, metav1.ListOptions{
		LabelSelector: d.cfg.PluginSelector,
		FieldSelector: "spec.nodeName=" + node,
	})
	if err != nil {
		return "", err
	}
	for _, p := range pods.Items {
		if p.Status.PodIP != "" && p.DeletionTimestamp == nil {
			return net.JoinHostPort(p.Status.PodIP, d.cfg.ControlPort), nil
		}
	}
	return "", fmt.Errorf("no node plugin running on node %s", node)
}

var nodeClient = &http.Client{Timeout: 10 * time.Second}

// callNode posts body to the node plugin, and reads the keyframe it answers with.
func callNode(ctx context.Context, url string, body any) (keyframe, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return keyframe{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return keyframe{}, err
	}
	resp, err := nodeClient.Do(req)
	if err != nil {
		return keyframe{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<10))
		return keyframe{}, fmt.Errorf("%s: %s", resp.Status, bytes.TrimSpace(msg))
	}
	var k keyframe
	return k, json.NewDecoder(resp.Body).Decode(&k)
}

func readJSON(path string, v any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}

func saveJSON(path string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	return writeFile(path, b)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
