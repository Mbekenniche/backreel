package csidriver

import (
	"cmp"
	"context"
	"net"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// wrapped is a wrapped driver that notes what it is asked.
type wrapped struct {
	csi.UnimplementedIdentityServer
	csi.UnimplementedControllerServer
	created     *csi.CreateVolumeRequest
	validated   *csi.ValidateVolumeCapabilitiesRequest
	snapshotted *csi.CreateSnapshotRequest
	// volumeID is the id of the volumes it makes, vol-1 by default.
	volumeID string
}

func (w *wrapped) GetPluginCapabilities(context.Context, *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error) {
	service := func(t csi.PluginCapability_Service_Type) *csi.PluginCapability {
		return &csi.PluginCapability{Type: &csi.PluginCapability_Service_{Service: &csi.PluginCapability_Service{Type: t}}}
	}
	return &csi.GetPluginCapabilitiesResponse{Capabilities: []*csi.PluginCapability{
		service(csi.PluginCapability_Service_CONTROLLER_SERVICE),
		service(csi.PluginCapability_Service_VOLUME_ACCESSIBILITY_CONSTRAINTS),
		service(csi.PluginCapability_Service_GROUP_CONTROLLER_SERVICE),
		{Type: &csi.PluginCapability_VolumeExpansion_{VolumeExpansion: &csi.PluginCapability_VolumeExpansion{
			Type: csi.PluginCapability_VolumeExpansion_ONLINE,
		}}},
	}}, nil
}

func (w *wrapped) ControllerGetCapabilities(context.Context, *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	var caps []*csi.ControllerServiceCapability
	for _, t := range []csi.ControllerServiceCapability_RPC_Type{
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
		csi.ControllerServiceCapability_RPC_EXPAND_VOLUME,
		csi.ControllerServiceCapability_RPC_MODIFY_VOLUME,
	} {
		caps = append(caps, &csi.ControllerServiceCapability{
			Type: &csi.ControllerServiceCapability_Rpc{Rpc: &csi.ControllerServiceCapability_RPC{Type: t}},
		})
	}
	return &csi.ControllerGetCapabilitiesResponse{Capabilities: caps}, nil
}

func (w *wrapped) CreateVolume(_ context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	w.created = req
	return &csi.CreateVolumeResponse{Volume: &csi.Volume{VolumeId: cmp.Or(w.volumeID, "vol-1"), CapacityBytes: req.GetCapacityRange().GetRequiredBytes()}}, nil
}

func (w *wrapped) ValidateVolumeCapabilities(_ context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	w.validated = req
	return &csi.ValidateVolumeCapabilitiesResponse{
		Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{VolumeCapabilities: req.GetVolumeCapabilities()},
	}, nil
}

// snapshotCut is when the snapshot of the wrapped driver was cut: the same for every call,
// as a driver answers a call made again with the same snapshot.
var snapshotCut = timestamppb.New(time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC))

func (w *wrapped) CreateSnapshot(_ context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	w.snapshotted = req
	return &csi.CreateSnapshotResponse{Snapshot: &csi.Snapshot{
		SnapshotId: "snap-1", SourceVolumeId: req.GetSourceVolumeId(), CreationTime: snapshotCut, ReadyToUse: true,
	}}, nil
}

// relay returns a driver in front of w.
func relay(t *testing.T, w *wrapped) *Driver {
	t.Helper()
	l := bufconn.Listen(1 << 20)
	s := grpc.NewServer()
	csi.RegisterIdentityServer(s, w)
	csi.RegisterControllerServer(s, w)
	go s.Serve(l)
	t.Cleanup(s.Stop)
	conn, err := grpc.NewClient("passthrough:///wrapped",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return l.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return newDriver(Config{Name: "csi.backreel.dev", Wrapped: "passthrough:///wrapped"}, conn)
}

func mountCapability(mode csi.VolumeCapability_AccessMode_Mode) *csi.VolumeCapability {
	return &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{FsType: "ext4"}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: mode},
	}
}

func TestCreateVolumeAsksForABlockDevice(t *testing.T) {
	w := &wrapped{}
	d := relay(t, w)
	resp, err := d.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name:               "pvc-1",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 1 << 30},
		VolumeCapabilities: []*csi.VolumeCapability{mountCapability(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)},
		Parameters:         map[string]string{"k": "v", pvcNameKey: "data", pvcNamespaceKey: "shop"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetVolume().GetVolumeId() != "vol-1" {
		t.Errorf("volume %q, want the wrapped driver's vol-1", resp.GetVolume().GetVolumeId())
	}
	got := w.created.GetVolumeCapabilities()
	if len(got) != 1 || got[0].GetBlock() == nil || got[0].GetMount() != nil {
		t.Fatalf("wrapped driver asked for %v, want one block device", got)
	}
	if m := got[0].GetAccessMode().GetMode(); m != csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER {
		t.Errorf("access mode %s, want the one asked for", m)
	}
	if w.created.GetName() != "pvc-1" || w.created.GetParameters()["k"] != "v" || w.created.GetCapacityRange().GetRequiredBytes() != 1<<30 {
		t.Errorf("request not relayed whole: %v", w.created)
	}
	if len(w.created.GetParameters()) != 1 {
		t.Errorf("parameters %v, want the metadata of the provisioner kept from the wrapped driver", w.created.GetParameters())
	}
}

func TestNoVolumeForSeveralNodes(t *testing.T) {
	w := &wrapped{}
	d := relay(t, w)
	_, err := d.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name:               "pvc-1",
		VolumeCapabilities: []*csi.VolumeCapability{mountCapability(csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER)},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("err %v, want InvalidArgument", err)
	}
	if w.created != nil {
		t.Error("the wrapped driver was asked")
	}

	resp, err := d.ValidateVolumeCapabilities(context.Background(), &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId:           "vol-1",
		VolumeCapabilities: []*csi.VolumeCapability{mountCapability(csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY)},
	})
	if err != nil || resp.GetConfirmed() != nil || resp.GetMessage() == "" {
		t.Errorf("got %v, %v; want not confirmed, with why", resp, err)
	}
}

func TestValidateConfirmsWhatWasAsked(t *testing.T) {
	w := &wrapped{}
	d := relay(t, w)
	asked := mountCapability(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)
	resp, err := d.ValidateVolumeCapabilities(context.Background(), &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId:           "vol-1",
		VolumeCapabilities: []*csi.VolumeCapability{asked},
	})
	if err != nil {
		t.Fatal(err)
	}
	if w.validated.GetVolumeCapabilities()[0].GetBlock() == nil {
		t.Error("the wrapped driver was not asked for a block device")
	}
	confirmed := resp.GetConfirmed().GetVolumeCapabilities()
	if len(confirmed) != 1 || confirmed[0].GetMount().GetFsType() != "ext4" {
		t.Errorf("confirmed %v, want the mount asked for", confirmed)
	}
}

func TestCapabilitiesKeptFromTheWrappedDriver(t *testing.T) {
	d := relay(t, &wrapped{})
	ctrl, err := d.ControllerGetCapabilities(context.Background(), &csi.ControllerGetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	var got []csi.ControllerServiceCapability_RPC_Type
	for _, c := range ctrl.GetCapabilities() {
		got = append(got, c.GetRpc().GetType())
	}
	if len(got) != 2 || got[0] != csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME ||
		got[1] != csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT {
		t.Errorf("controller capabilities %v, want volumes and snapshots, no expansion nor modification", got)
	}

	plugin, err := d.GetPluginCapabilities(context.Background(), &csi.GetPluginCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if n := len(plugin.GetCapabilities()); n != 2 {
		t.Errorf("%d plugin capabilities, want the controller and the topology only: %v", n, plugin.GetCapabilities())
	}
}
