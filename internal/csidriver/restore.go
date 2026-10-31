package csidriver

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// A claim made from a keyframe, with the annotation restore-at, asks for its source
// volume as it was at that instant. Its volume is made from the snapshot by the wrapped
// driver; when the node first stages it, the writes of the source volume's journal, from
// the keyframe's lo to the last FLUSH at or before the instant, are written to its block
// device, before its agent serves it. Its own journal starts there.

const (
	// restoreAtKey is the annotation of the claim, then a key of the volume's context.
	restoreAtKey = "backreel.dev/restore-at"
	// restoreFromKey is the snapshot the volume is made from, in its context.
	restoreFromKey = "backreel.dev/restore-from"
	// The metadata the provisioner adds to the parameters, with --extra-create-metadata.
	pvcNameKey      = "csi.storage.k8s.io/pvc/name"
	pvcNamespaceKey = "csi.storage.k8s.io/pvc/namespace"
)

// restoreContext returns the context that tells the node to restore the volume, when the
// claim has the annotation and the volume is made from a snapshot.
func (d *Driver) restoreContext(ctx context.Context, req *csi.CreateVolumeRequest, namespace, name string) (map[string]string, error) {
	snap := req.GetVolumeContentSource().GetSnapshot()
	if snap == nil || d.kube == nil || name == "" {
		return nil, nil
	}
	pvc, err := d.kube.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "read the claim %s/%s: %v", namespace, name, err)
	}
	at, ok := pvc.Annotations[restoreAtKey]
	if !ok {
		return nil, nil
	}
	t, err := time.Parse(time.RFC3339Nano, at)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "annotation %s: %v", restoreAtKey, err)
	}
	return map[string]string{
		restoreAtKey:   t.UTC().Format(time.RFC3339Nano),
		restoreFromKey: snap.GetSnapshotId(),
	}, nil
}

func (p paths) restored() string { return filepath.Join(p.state, "restored.json") }

// restore brings the block device of a new volume to the instant its context names, once.
func (d *Driver) restore(ctx context.Context, volume string, vc map[string]string, p paths) error {
	at, snap := vc[restoreAtKey], vc[restoreFromKey]
	if at == "" {
		return nil
	}
	if _, err := os.Stat(p.restored()); err == nil {
		return nil
	}
	if d.bucket == nil {
		return status.Error(codes.FailedPrecondition, "no bucket to restore from: the node has no --to")
	}
	dir := filepath.Join(p.state, "restore")
	if err := os.RemoveAll(dir); err != nil {
		return status.Error(codes.Internal, err.Error())
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return status.Error(codes.Internal, err.Error())
	}
	defer os.RemoveAll(dir)

	start := time.Now()
	kf := filepath.Join(dir, "keyframe.json")
	var k keyframe
	err := d.bucket.Within("snapshots").Get(ctx, url.PathEscape(snap)+".json", kf)
	if err == nil {
		err = readJSON(kf, &k)
	}
	if err != nil {
		return status.Errorf(codes.FailedPrecondition, "snapshot %s is not a keyframe: %v", snap, err)
	}
	n, err := d.fetchJournal(ctx, k, dir)
	if err != nil {
		return status.Errorf(codes.Unavailable, "fetch the journal of %s: %v", k.Volume, err)
	}
	out, err := exec.CommandContext(ctx, d.cfg.Replay, "--journal-dir", dir, "--at", at, "--onto", p.device(),
		"--from", strconv.FormatUint(k.Lo, 10), "--upto", strconv.FormatUint(k.Upto, 10)).CombinedOutput()
	report := strings.TrimSpace(string(out))
	if err != nil {
		// Most often the bucket does not reach past the instant yet: later, it will.
		return status.Errorf(codes.Unavailable, "replay the journal of %s at %s: %v: %s", k.Volume, at, err, report)
	}
	slog.Info("volume restored", "volume", volume, "from", k.Volume, "keyframe", k.Name, "at", at,
		"segments", n, "took", time.Since(start), "replay", report)
	return saveJSON(p.restored(), map[string]string{
		"source": k.Volume, "keyframe": k.Name, "snapshot": k.Snapshot, "at": at, "replay": report,
	})
}

// fetchJournal downloads to dir the segments of the keyframe's volume from the one that
// holds its lo on, and returns how many. The whole journal after it comes along: what
// lies past the instant is not known before reading it.
func (d *Driver) fetchJournal(ctx context.Context, k keyframe, dir string) (int, error) {
	src := d.bucket.Within("volumes/" + url.PathEscape(k.Volume))
	names, err := src.Names(ctx)
	if err != nil {
		return 0, err
	}
	type seg struct {
		name  string
		first uint64
	}
	// In order: the names are, and their numbers are zero-padded.
	var segs []seg
	for _, n := range names {
		num, ok := strings.CutSuffix(n, ".jnl")
		if ok {
			num, ok = strings.CutPrefix(num, "seg-")
		}
		if !ok {
			continue
		}
		if first, err := strconv.ParseUint(num, 10, 64); err == nil {
			segs = append(segs, seg{n, first})
		}
	}
	i := 0
	for j, s := range segs {
		if s.first <= k.Lo {
			i = j
		}
	}
	if len(segs) == 0 || segs[i].first > k.Lo {
		return 0, fmt.Errorf("the bucket holds no segment with #%d", k.Lo)
	}
	for _, s := range segs[i:] {
		if err := src.Get(ctx, s.name, filepath.Join(dir, s.name)); err != nil {
			return 0, err
		}
	}
	return len(segs) - i, nil
}
