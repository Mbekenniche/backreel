package csidriver

import (
	"context"
	"maps"
	"strings"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The controller relays every call to the wrapped driver. Whatever the CO asks for, it
// asks the wrapped driver for a block device: the node serves its ublk disk over it.
// Volume and snapshot ids are those of the wrapped driver.

// relayed are the controller capabilities kept from the wrapped driver. Not kept:
// expansion (a ublk disk keeps its size), and what this driver does not relay.
var relayed = map[csi.ControllerServiceCapability_RPC_Type]bool{
	csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME:         true,
	csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME:     true,
	csi.ControllerServiceCapability_RPC_LIST_VOLUMES:                 true,
	csi.ControllerServiceCapability_RPC_LIST_VOLUMES_PUBLISHED_NODES: true,
	csi.ControllerServiceCapability_RPC_GET_CAPACITY:                 true,
	csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT:       true,
	csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS:               true,
	csi.ControllerServiceCapability_RPC_GET_SNAPSHOT:                 true,
	csi.ControllerServiceCapability_RPC_CLONE_VOLUME:                 true,
	csi.ControllerServiceCapability_RPC_PUBLISH_READONLY:             true,
}

// blockCapability is the capability to ask the wrapped driver for: a block device, with
// the access mode the CO asks for. A volume is journaled by an agent on one node, so it
// is never given to several nodes.
func blockCapability(c *csi.VolumeCapability) (*csi.VolumeCapability, error) {
	if c == nil {
		return nil, status.Error(codes.InvalidArgument, "no volume capability")
	}
	switch m := c.GetAccessMode().GetMode(); m {
	case csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER, csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER, csi.VolumeCapability_AccessMode_SINGLE_NODE_MULTI_WRITER:
	default:
		return nil, status.Errorf(codes.InvalidArgument, "access mode %s: a backreel volume is on one node", m)
	}
	return &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
		AccessMode: c.GetAccessMode(),
	}, nil
}

func blockCapabilities(caps []*csi.VolumeCapability) ([]*csi.VolumeCapability, error) {
	if len(caps) == 0 {
		return nil, status.Error(codes.InvalidArgument, "no volume capability")
	}
	out := make([]*csi.VolumeCapability, len(caps))
	for i, c := range caps {
		b, err := blockCapability(c)
		if err != nil {
			return nil, err
		}
		out[i] = b
	}
	return out, nil
}

func (d *Driver) ControllerGetCapabilities(ctx context.Context, req *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	resp, err := d.controller.ControllerGetCapabilities(ctx, req)
	if err != nil {
		return nil, err
	}
	var caps []*csi.ControllerServiceCapability
	for _, c := range resp.GetCapabilities() {
		if relayed[c.GetRpc().GetType()] {
			caps = append(caps, c)
		}
	}
	return &csi.ControllerGetCapabilitiesResponse{Capabilities: caps}, nil
}

// metadata takes out of the parameters what the sidecars add to them: it is for this
// driver, not the wrapped one.
func metadata(params map[string]string) map[string]string {
	md := map[string]string{}
	for k, v := range params {
		if strings.HasPrefix(k, "csi.storage.k8s.io/") {
			md[k] = v
			delete(params, k)
		}
	}
	return md
}

// CreateVolume has the wrapped driver create a block volume. Its journal is made on the
// node, when the volume is first staged; so is its restore, when its claim asks for one.
// A clone of a volume in use is a copy of its disk cut while it was written: the copy is
// a keyframe of the source volume, which the node brings to the first consistent point
// it serves, as a volume made from a keyframe.
func (d *Driver) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	caps, err := blockCapabilities(req.GetVolumeCapabilities())
	if err != nil {
		return nil, err
	}
	req.VolumeCapabilities = caps
	md := metadata(req.GetParameters())
	restore, err := d.restoreContext(ctx, req, md[pvcNamespaceKey], md[pvcNameKey])
	if err != nil {
		return nil, err
	}
	var resp *csi.CreateVolumeResponse
	if src := req.GetVolumeContentSource().GetVolume(); src != nil {
		var kp *keep
		if name := md[pvcNameKey]; name != "" && d.kube != nil {
			kp = d.keepOnClaim(md[pvcNamespaceKey], name)
		}
		k, ok, err := d.bracket(ctx, src.GetVolumeId(), req.GetName(), kp, func() (keyframe, error) {
			var err error
			if resp, err = d.controller.CreateVolume(ctx, req); err != nil {
				return keyframe{}, err
			}
			return keyframe{Snapshot: resp.GetVolume().GetVolumeId(), Created: time.Now().UTC()}, nil
		})
		if err != nil {
			return nil, err
		}
		if ok {
			restore = map[string]string{restoreFromKey: k.Snapshot}
		}
	} else if resp, err = d.controller.CreateVolume(ctx, req); err != nil {
		return nil, err
	}
	if len(restore) == 0 {
		return resp, nil
	}
	if resp.Volume.VolumeContext == nil {
		resp.Volume.VolumeContext = map[string]string{}
	}
	maps.Copy(resp.Volume.VolumeContext, restore)
	return resp, nil
}

// DeleteVolume deletes the volume of the wrapped driver. Its journal stays on the node.
func (d *Driver) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	return d.controller.DeleteVolume(ctx, req)
}

func (d *Driver) ControllerPublishVolume(ctx context.Context, req *csi.ControllerPublishVolumeRequest) (*csi.ControllerPublishVolumeResponse, error) {
	c, err := blockCapability(req.GetVolumeCapability())
	if err != nil {
		return nil, err
	}
	req.VolumeCapability = c
	return d.controller.ControllerPublishVolume(ctx, req)
}

func (d *Driver) ControllerUnpublishVolume(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest) (*csi.ControllerUnpublishVolumeResponse, error) {
	return d.controller.ControllerUnpublishVolume(ctx, req)
}

// ValidateVolumeCapabilities confirms the capabilities asked for when the wrapped driver
// confirms them as block devices.
func (d *Driver) ValidateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	asked := req.GetVolumeCapabilities()
	if len(asked) == 0 {
		return nil, status.Error(codes.InvalidArgument, "no volume capability")
	}
	caps, err := blockCapabilities(asked)
	if err != nil {
		return &csi.ValidateVolumeCapabilitiesResponse{Message: status.Convert(err).Message()}, nil
	}
	req.VolumeCapabilities = caps
	resp, err := d.controller.ValidateVolumeCapabilities(ctx, req)
	if err != nil || resp.GetConfirmed() == nil {
		return resp, err
	}
	resp.Confirmed.VolumeCapabilities = asked
	return resp, nil
}

func (d *Driver) ListVolumes(ctx context.Context, req *csi.ListVolumesRequest) (*csi.ListVolumesResponse, error) {
	return d.controller.ListVolumes(ctx, req)
}

func (d *Driver) GetCapacity(ctx context.Context, req *csi.GetCapacityRequest) (*csi.GetCapacityResponse, error) {
	if len(req.GetVolumeCapabilities()) > 0 {
		caps, err := blockCapabilities(req.GetVolumeCapabilities())
		if err != nil {
			return nil, err
		}
		req.VolumeCapabilities = caps
	}
	return d.controller.GetCapacity(ctx, req)
}

func (d *Driver) DeleteSnapshot(ctx context.Context, req *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	return d.controller.DeleteSnapshot(ctx, req)
}

func (d *Driver) ListSnapshots(ctx context.Context, req *csi.ListSnapshotsRequest) (*csi.ListSnapshotsResponse, error) {
	return d.controller.ListSnapshots(ctx, req)
}

func (d *Driver) GetSnapshot(ctx context.Context, req *csi.GetSnapshotRequest) (*csi.GetSnapshotResponse, error) {
	return d.controller.GetSnapshot(ctx, req)
}
