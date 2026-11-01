package csidriver

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"k8s.io/mount-utils"
)

func TestOnlyTheOwnerOfADiskIsTakenOver(t *testing.T) {
	t0 := time.Date(2026, 11, 1, 1, 0, 0, 0, time.UTC)
	c := func(volume string, disk int, boot string, at time.Duration, device bool) claim {
		return claim{staged: staged{Volume: volume, Disk: disk, Boot: boot}, at: t0.Add(at), device: device}
	}
	claims := []claim{
		c("left", 0, "b", 0, true),          // staged on disk 0, then done with
		c("now", 0, "b", time.Minute, true), // staged on disk 0 since
		c("unpublished", 1, "b", 0, false),  // its block device is gone
		c("other-boot", 2, "a", 0, true),    // the CO stages it again
		c("disk-gone", 3, "b", 0, true),     // nothing to take over
		c("alone", 4, "b", 0, true),
	}
	exists := func(id int) bool { return id != 3 }
	owned, stale := owners(claims, "b", exists)
	names := func(cs []claim) []string {
		var n []string
		for _, c := range cs {
			n = append(n, c.Volume)
		}
		slices.Sort(n)
		return n
	}
	if got := names(owned); !slices.Equal(got, []string{"alone", "now"}) {
		t.Errorf("taken over %v, want alone and now", got)
	}
	if got := names(stale); !slices.Equal(got, []string{"left", "unpublished"}) {
		t.Errorf("stale %v, want left and unpublished", got)
	}
}

// wrappedNode is the node service of a wrapped driver that stages, and that fails its
// next NodeUnstageVolume calls with fail, or answers NotFound when it forgot the volume.
type wrappedNode struct {
	csi.UnimplementedIdentityServer
	csi.UnimplementedNodeServer
	fail      []error
	forgot    bool
	unstaged  int
	published int
}

func (w *wrappedNode) NodeGetCapabilities(context.Context, *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	return &csi.NodeGetCapabilitiesResponse{Capabilities: []*csi.NodeServiceCapability{{
		Type: &csi.NodeServiceCapability_Rpc{Rpc: &csi.NodeServiceCapability_RPC{Type: csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME}},
	}}}, nil
}

func (w *wrappedNode) NodeUnpublishVolume(context.Context, *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	if w.forgot {
		return nil, status.Error(codes.NotFound, "volume id does not exist in the volumes list")
	}
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

func (w *wrappedNode) NodeUnstageVolume(context.Context, *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
	if w.forgot {
		return nil, status.Error(codes.NotFound, "volume id does not exist in the volumes list")
	}
	if len(w.fail) > 0 {
		err := w.fail[0]
		w.fail = w.fail[1:]
		return nil, err
	}
	w.unstaged++
	return &csi.NodeUnstageVolumeResponse{}, nil
}

// nodeRelay returns a node driver in front of w, with a fake mounter, its state in a
// directory of its own.
func nodeRelay(t *testing.T, w *wrappedNode) *Driver {
	t.Helper()
	l := bufconn.Listen(1 << 20)
	s := grpc.NewServer()
	csi.RegisterIdentityServer(s, w)
	csi.RegisterNodeServer(s, w)
	go s.Serve(l)
	t.Cleanup(s.Stop)
	conn, err := grpc.NewClient("passthrough:///wrapped",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return l.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	dir := t.TempDir()
	d := newDriver(Config{Name: "csi.backreel.dev", Node: true, StateDir: filepath.Join(dir, "state"), WrappedDir: filepath.Join(dir, "wrapped")}, conn)
	d.mounter = &mount.SafeFormatAndMount{Interface: mount.NewFakeMounter(nil)}
	return d
}

// stagedVolume leaves what a staged volume leaves on the node, and returns its staging
// target and its staged.json.
func stagedVolume(t *testing.T, d *Driver, volume string) (target, file string) {
	t.Helper()
	p, err := d.paths(volume)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(p.state, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := saveJSON(p.staged(), staged{Volume: volume, Disk: 0, Boot: "b"}); err != nil {
		t.Fatal(err)
	}
	target = filepath.Join(t.TempDir(), "staging")
	if err := os.MkdirAll(target, 0o750); err != nil {
		t.Fatal(err)
	}
	return target, p.staged()
}

func TestUnstageThatFailsIsDoneAgain(t *testing.T) {
	w := &wrappedNode{fail: []error{status.Error(codes.Internal, "volume is still published")}}
	d := nodeRelay(t, w)
	target, file := stagedVolume(t, d, "vol-1")
	req := &csi.NodeUnstageVolumeRequest{VolumeId: "vol-1", StagingTargetPath: target}

	if _, err := d.NodeUnstageVolume(context.Background(), req); status.Code(err) != codes.Internal {
		t.Fatalf("err %v, want the wrapped driver's Internal", err)
	}
	if _, err := os.Stat(target); err != nil {
		t.Errorf("the staging target is gone after a failed unstage: %v", err)
	}
	if _, err := os.Stat(file); err != nil {
		t.Errorf("staged.json is gone after a failed unstage: %v", err)
	}
	if _, err := d.NodeUnstageVolume(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if w.unstaged != 1 {
		t.Errorf("the wrapped driver unstaged %d times, want once", w.unstaged)
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Errorf("staged.json left once unstaged: %v", err)
	}
}

func TestUnstageOfAVolumeTheWrappedDriverForgot(t *testing.T) {
	d := nodeRelay(t, &wrappedNode{forgot: true})
	target, file := stagedVolume(t, d, "vol-1")
	if _, err := d.NodeUnstageVolume(context.Background(), &csi.NodeUnstageVolumeRequest{VolumeId: "vol-1", StagingTargetPath: target}); err != nil {
		t.Fatalf("err %v, want a NotFound of the wrapped driver taken as done", err)
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Errorf("staged.json left: %v", err)
	}
}
