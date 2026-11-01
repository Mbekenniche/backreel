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
//
// Without the annotation, the claim asks for the snapshot itself. A keyframe, copied
// while the disk was written, is no state the disk was ever in: its volume is brought to
// the first consistent point the keyframe serves, the first FLUSH from its upto on. So is
// a clone of a volume in use: its copy is a keyframe of the source volume, noted under
// the id of the clone.

const (
	// restoreAtKey is the annotation of the claim, then a key of the volume's context.
	restoreAtKey = "backreel.dev/restore-at"
	// restoreFromKey is the copy the volume is made from, a snapshot or, for a clone,
	// the volume itself, in its context: the keyframe is found under its id.
	restoreFromKey = "backreel.dev/restore-from"
	// The metadata the provisioner adds to the parameters, with --extra-create-metadata.
	pvcNameKey      = "csi.storage.k8s.io/pvc/name"
	pvcNamespaceKey = "csi.storage.k8s.io/pvc/namespace"
)

// restoreContext returns the context that tells the node to restore the volume, when it
// is made from a keyframe, or from a snapshot and its claim has the annotation. The
// instant must be one the keyframe restores: refused here, the claim says why; on the
// node, it would only fail its pod, again and again.
func (d *Driver) restoreContext(ctx context.Context, req *csi.CreateVolumeRequest, namespace, name string) (map[string]string, error) {
	snap := req.GetVolumeContentSource().GetSnapshot()
	clone := req.GetVolumeContentSource().GetVolume()
	if (snap == nil && clone == nil) || d.kube == nil || name == "" {
		return nil, nil
	}
	pvc, err := d.kube.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "read the claim %s/%s: %v", namespace, name, err)
	}
	at, asked := pvc.Annotations[restoreAtKey]
	src := pvc.Spec.DataSource
	if snap == nil || src == nil || src.Kind != "VolumeSnapshot" {
		if asked {
			return nil, status.Errorf(codes.InvalidArgument, "claim %s/%s: %s needs a VolumeSnapshot as data source", namespace, name, restoreAtKey)
		}
		return nil, nil
	}
	vs, err := d.dyn.Resource(volumeSnapshots).Namespace(namespace).Get(ctx, src.Name, metav1.GetOptions{})
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "read the VolumeSnapshot %s/%s: %v", namespace, src.Name, err)
	}
	earliest, err := time.Parse(time.RFC3339Nano, vs.GetAnnotations()[earliestKey])
	switch {
	case err != nil && asked:
		return nil, status.Errorf(codes.FailedPrecondition,
			"VolumeSnapshot %s/%s is not a keyframe: it restores no instant (taken of a volume no pod used?)", namespace, src.Name)
	case err != nil:
		// A snapshot of a volume no pod used: nothing wrote to it while it was cut.
		return nil, nil
	case !asked:
		return map[string]string{restoreFromKey: snap.GetSnapshotId()}, nil
	}
	t, err := time.Parse(time.RFC3339Nano, at)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "annotation %s: %v", restoreAtKey, err)
	}
	if err := restores(earliest, t, time.Now()); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "VolumeSnapshot %s/%s %v", namespace, src.Name, err)
	}
	return map[string]string{
		restoreAtKey:   t.UTC().Format(time.RFC3339Nano),
		restoreFromKey: snap.GetSnapshotId(),
	}, nil
}

// restores tells why a keyframe that restores from earliest on cannot restore the
// instant t, if it cannot. The journal may still hold no consistent point between
// earliest and t: the node tells.
func restores(earliest, t, now time.Time) error {
	switch {
	case t.After(now):
		return fmt.Errorf("cannot restore %s: that is in the future", t.UTC().Format(time.RFC3339Nano))
	case t.Before(earliest):
		return fmt.Errorf("restores from %s on, not at %s: make the claim from an earlier one",
			earliest.UTC().Format(time.RFC3339Nano), t.UTC().Format(time.RFC3339Nano))
	}
	return nil
}

func (p paths) restored() string { return filepath.Join(p.state, "restored.json") }

// restore brings the block device of a new volume to the instant its context names, or
// to the first consistent point of its keyframe, once.
func (d *Driver) restore(ctx context.Context, volume string, vc map[string]string, p paths) error {
	at, snap := vc[restoreAtKey], vc[restoreFromKey]
	if snap == "" {
		return nil
	}
	if _, err := os.Stat(p.restored()); err == nil {
		return nil
	}
	// A volume with a journal, here or continued from the bucket, was served already,
	// here or on another node: restored then.
	if segs, err := localSegments(p); err != nil {
		return status.Error(codes.Internal, err.Error())
	} else if len(segs) > 0 {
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
		return status.Errorf(codes.FailedPrecondition, "%s is not a keyframe: %v", snap, err)
	}
	if at == "" && k.Lo == k.Upto {
		// Nothing was written while the copy was cut: it is exact. A FLUSH after it may
		// never come, from a volume left alone.
		slog.Info("volume restored", "volume", volume, "from", k.Volume, "keyframe", k.Name, "exact", true)
		return saveJSON(p.restored(), map[string]string{
			"source": k.Volume, "keyframe": k.Name, "snapshot": k.Snapshot, "replay": "none: the copy is exact",
		})
	}
	instant, _ := time.Parse(time.RFC3339Nano, at)
	n, held, err := d.fetchJournal(ctx, k, instant, dir)
	if err != nil {
		return status.Errorf(codes.Unavailable, "fetch the journal of %s: %v", k.Volume, err)
	}
	args := []string{"--journal-dir", dir, "--onto", p.device(),
		"--from", strconv.FormatUint(k.Lo, 10), "--upto", strconv.FormatUint(k.Upto, 10)}
	if at == "" {
		at = "first"
		args = append(args, "--first")
	} else {
		args = append(args, "--at", at)
	}
	out, err := exec.CommandContext(ctx, d.cfg.Replay, args...).CombinedOutput()
	report := strings.TrimSpace(string(out))
	if err != nil {
		// Most often the bucket does not reach past the instant yet: later, it will.
		return status.Errorf(codes.Unavailable, "replay the journal of %s at %s: %v: %s", k.Volume, at, err, report)
	}
	slog.Info("volume restored", "volume", volume, "from", k.Volume, "keyframe", k.Name, "at", at,
		"segments", n, "of", held, "took", time.Since(start), "replay", report)
	return saveJSON(p.restored(), map[string]string{
		"source": k.Volume, "keyframe": k.Name, "snapshot": k.Snapshot, "at": at, "replay": report,
	})
}

// fetchJournal downloads to dir the segments of the keyframe's volume from the one that
// holds its lo on, up to the one where the replay to the instant at, or to the first
// point of the keyframe when at is zero, ends. Returns how many, and of how many from lo
// on.
func (d *Driver) fetchJournal(ctx context.Context, k keyframe, at time.Time, dir string) (int, int, error) {
	src := d.bucket.Within("volumes/" + url.PathEscape(k.Volume))
	names, err := src.Names(ctx)
	if err != nil {
		return 0, 0, err
	}
	segs := segments(names, ".jnl")
	i := 0
	for j, s := range segs {
		if s.first <= k.Lo {
			i = j
		}
	}
	if len(segs) == 0 || segs[i].first > k.Lo {
		return 0, 0, fmt.Errorf("the bucket holds no segment with #%d", k.Lo)
	}
	n := 0
	for _, s := range segs[i:] {
		path := filepath.Join(dir, s.name)
		if err := src.Get(ctx, s.name, path); err != nil {
			return 0, 0, err
		}
		n++
		if ends, err := replayEnds(path, k, at); err != nil {
			return 0, 0, err
		} else if ends {
			break
		}
	}
	return n, len(segs) - i, nil
}
