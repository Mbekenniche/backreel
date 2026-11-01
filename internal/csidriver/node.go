package csidriver

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/mount-utils"
)

// On the node, a volume is the block device that the wrapped driver stages and publishes
// into WrappedDir, an agent that serves a ublk disk over it and journals every write,
// and that disk, mounted at the staging path, or given raw to the pods.

// paths are where the node keeps what serves a volume.
type paths struct {
	state   string // the journal, and staged.json
	wrapped string // the staging path and block device of the wrapped driver
}

func (d *Driver) paths(volume string) (paths, error) {
	name := url.PathEscape(volume)
	if volume == "" || name == "." || name == ".." {
		return paths{}, status.Errorf(codes.InvalidArgument, "volume id %q", volume)
	}
	return paths{
		state:   filepath.Join(d.cfg.StateDir, "volumes", name),
		wrapped: filepath.Join(d.cfg.WrappedDir, name),
	}, nil
}

func (p paths) journal() string        { return filepath.Join(p.state, "journal") }
func (p paths) staged() string         { return filepath.Join(p.state, "staged.json") }
func (p paths) ready() string          { return filepath.Join(p.state, "ready") }
func (p paths) wrappedStaging() string { return filepath.Join(p.wrapped, "staging") }
func (p paths) device() string         { return filepath.Join(p.wrapped, "device") }

// staged is what staged.json keeps of a staged volume, to take its disk over after a
// restart of the plugin.
type staged struct {
	Volume string `json:"volume"`
	Disk   int    `json:"disk"`
	// Boot is the boot of the node the disk was made in: a disk does not outlive one.
	Boot string `json:"boot"`
}

func bootID() string {
	b, _ := os.ReadFile("/proc/sys/kernel/random/boot_id")
	return strings.TrimSpace(string(b))
}

// lock serializes the calls on a volume, which the CO may repeat or overlap.
func (d *Driver) lock(volume string) func() {
	d.mu.Lock()
	l, ok := d.locks[volume]
	if !ok {
		l = new(sync.Mutex)
		d.locks[volume] = l
	}
	d.mu.Unlock()
	l.Lock()
	return l.Unlock
}

func (d *Driver) agent(volume string) *agent {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.agents[volume]
}

// claim is what a staged.json says of a disk, and what the node shows of it.
type claim struct {
	staged
	file string
	// at is when the volume was last staged; device, whether its block device is there.
	at     time.Time
	device bool
}

// owners sorts the claims of this boot to disks still there: those to take over, one per
// disk, and those left by volumes the CO is done with. The kernel gives the id of a disk
// again only once that disk is gone, so of two claims to a disk the older one is stale;
// so is one whose block device was unpublished. After a restart of the node, the CO
// stages the volumes again: the claims of another boot are neither.
func owners(claims []claim, boot string, exists func(int) bool) (owned, stale []claim) {
	newest := map[int]claim{}
	for _, c := range claims {
		switch {
		case c.Boot != boot || !exists(c.Disk):
		case !c.device:
			stale = append(stale, c)
		default:
			if n, ok := newest[c.Disk]; !ok || c.at.After(n.at) {
				if ok {
					stale = append(stale, n)
				}
				newest[c.Disk] = c
			} else {
				stale = append(stale, c)
			}
		}
	}
	for _, c := range newest {
		owned = append(owned, c)
	}
	return owned, stale
}

// takeOver starts the agents of the volumes staged before the plugin restarted again.
// Their disks outlived the agents, which died with the plugin, and the kernel holds their
// I/O until the new agents take them over. A stale claim is removed: taken for true, it
// would have an agent take over the disk of another volume.
func (d *Driver) takeOver() error {
	files, err := filepath.Glob(filepath.Join(d.cfg.StateDir, "volumes", "*", "staged.json"))
	if err != nil {
		return err
	}
	var claims []claim
	for _, f := range files {
		c := claim{file: f}
		b, err := os.ReadFile(f)
		if err == nil {
			err = json.Unmarshal(b, &c.staged)
		}
		var info os.FileInfo
		if err == nil {
			info, err = os.Stat(f)
		}
		var p paths
		if err == nil {
			p, err = d.paths(c.Volume)
		}
		if err != nil {
			slog.Warn("skipped a staged volume", "file", f, "err", err)
			continue
		}
		_, err = os.Stat(p.device())
		c.at, c.device = info.ModTime(), err == nil
		claims = append(claims, c)
	}
	owned, stale := owners(claims, bootID(), diskExists)
	for _, c := range stale {
		slog.Warn("a staged volume left behind: not taken over", "volume", c.Volume, "disk", c.Disk, "device", c.device)
		if err := os.Remove(c.file); err != nil {
			return err
		}
	}
	for _, c := range owned {
		p, err := d.paths(c.Volume)
		if err != nil {
			return err
		}
		slog.Info("taking over the disk of a staged volume", "volume", c.Volume, "disk", c.Disk)
		d.agents[c.Volume] = takeOverAgent(d.cfg.Agent, c.Volume, p, c.Disk)
	}
	return nil
}

func (d *Driver) NodeGetCapabilities(context.Context, *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	return &csi.NodeGetCapabilitiesResponse{Capabilities: []*csi.NodeServiceCapability{{
		Type: &csi.NodeServiceCapability_Rpc{Rpc: &csi.NodeServiceCapability_RPC{Type: csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME}},
	}}}, nil
}

// NodeGetInfo is that of the wrapped driver: its node id and topology place the volumes.
func (d *Driver) NodeGetInfo(ctx context.Context, req *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	return d.node.NodeGetInfo(ctx, req)
}

// NodeStageVolume serves the volume through a ublk disk and, unless the volume is raw,
// mounts the disk at the staging path, formatting it the first time.
func (d *Driver) NodeStageVolume(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	p, err := d.paths(req.GetVolumeId())
	if err != nil {
		return nil, err
	}
	target := req.GetStagingTargetPath()
	if target == "" {
		return nil, status.Error(codes.InvalidArgument, "no staging target path")
	}
	block, err := blockCapability(req.GetVolumeCapability())
	if err != nil {
		return nil, err
	}
	defer d.lock(req.GetVolumeId())()

	disk, err := d.serveDisk(ctx, req, p, block)
	if err != nil {
		return nil, err
	}
	m := req.GetVolumeCapability().GetMount()
	if m == nil {
		return &csi.NodeStageVolumeResponse{}, nil
	}
	if err := os.MkdirAll(target, 0o750); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if mounted, err := d.mounter.Interface.IsMountPoint(target); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	} else if mounted {
		return &csi.NodeStageVolumeResponse{}, nil
	}
	dev := blockDevice(disk)
	if err := d.mounter.FormatAndMount(dev, target, cmp.Or(m.GetFsType(), "ext4"), m.GetMountFlags()); err != nil {
		return nil, status.Errorf(codes.Internal, "mount %s at %s: %v", dev, target, err)
	}
	return &csi.NodeStageVolumeResponse{}, nil
}

// serveDisk returns the id of the ublk disk of the volume once served. The first time,
// the wrapped driver stages the volume and publishes its block device, and an agent is
// started that serves the disk over that device.
func (d *Driver) serveDisk(ctx context.Context, req *csi.NodeStageVolumeRequest, p paths, block *csi.VolumeCapability) (int, error) {
	volume := req.GetVolumeId()
	a := d.agent(volume)
	if a == nil || a.gone() {
		if err := d.wrappedStage(ctx, req, p, block); err != nil {
			return -1, err
		}
		if err := d.continueJournal(ctx, volume, p); err != nil {
			return -1, status.Errorf(codes.Unavailable, "continue the journal of %s: %v", volume, err)
		}
		// A volume to restore is brought to its instant before anything writes to it.
		if err := d.restore(ctx, volume, req.GetVolumeContext(), p); err != nil {
			return -1, err
		}
		if err := os.MkdirAll(p.journal(), 0o700); err != nil {
			return -1, status.Error(codes.Internal, err.Error())
		}
		a = startAgent(d.cfg.Agent, volume, p)
		d.mu.Lock()
		d.agents[volume] = a
		d.mu.Unlock()
	}
	disk, err := a.waitServed(ctx)
	if ctx.Err() != nil {
		// The agent keeps starting: the call repeated finds it.
		return -1, status.FromContextError(ctx.Err()).Err()
	} else if err != nil {
		return -1, status.Errorf(codes.Internal, "serve the disk of %s: %v", volume, err)
	}
	b, _ := json.Marshal(staged{Volume: volume, Disk: disk, Boot: bootID()})
	if err := writeFile(p.staged(), b); err != nil {
		return -1, status.Error(codes.Internal, err.Error())
	}
	return disk, nil
}

// wrappedStage has the wrapped driver stage the volume, if it stages, and publish its
// block device at p.device().
func (d *Driver) wrappedStage(ctx context.Context, req *csi.NodeStageVolumeRequest, p paths, block *csi.VolumeCapability) error {
	stages, err := d.wrappedStages(ctx)
	if err != nil {
		return err
	}
	staging := ""
	if stages {
		staging = p.wrappedStaging()
		if err := os.MkdirAll(staging, 0o750); err != nil {
			return status.Error(codes.Internal, err.Error())
		}
		if _, err := d.node.NodeStageVolume(ctx, &csi.NodeStageVolumeRequest{
			VolumeId:          req.GetVolumeId(),
			PublishContext:    req.GetPublishContext(),
			StagingTargetPath: staging,
			VolumeCapability:  block,
			Secrets:           req.GetSecrets(),
			VolumeContext:     req.GetVolumeContext(),
		}); err != nil {
			return err
		}
	}
	_, err = d.node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:          req.GetVolumeId(),
		PublishContext:    req.GetPublishContext(),
		StagingTargetPath: staging,
		TargetPath:        p.device(),
		VolumeCapability:  block,
		Secrets:           req.GetSecrets(),
		VolumeContext:     req.GetVolumeContext(),
	})
	return err
}

func (d *Driver) wrappedStages(ctx context.Context) (bool, error) {
	resp, err := d.node.NodeGetCapabilities(ctx, &csi.NodeGetCapabilitiesRequest{})
	if err != nil {
		return false, err
	}
	for _, c := range resp.GetCapabilities() {
		if c.GetRpc().GetType() == csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME {
			return true, nil
		}
	}
	return false, nil
}

// NodeUnstageVolume unmounts the disk, stops its agent, which removes the disk, and has
// the wrapped driver unpublish and unstage its block device. The journal stays.
func (d *Driver) NodeUnstageVolume(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
	volume := req.GetVolumeId()
	p, err := d.paths(volume)
	if err != nil {
		return nil, err
	}
	target := req.GetStagingTargetPath()
	if target == "" {
		return nil, status.Error(codes.InvalidArgument, "no staging target path")
	}
	defer d.lock(volume)()

	// Unmounted while the agent still serves the disk: unmounting writes to it. The
	// directory stays until all is done, for the CO to remove: gone, it would tell the CO
	// repeating a call that failed further on that nothing is left to do.
	mounted, err := d.mounter.Interface.IsMountPoint(target)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, status.Errorf(codes.Internal, "unmount %s: %v", target, err)
	}
	if mounted {
		if err := d.mounter.Unmount(target); err != nil {
			return nil, status.Errorf(codes.Internal, "unmount %s: %v", target, err)
		}
	}
	if a := d.agent(volume); a != nil {
		if err := a.stop(ctx); err != nil {
			return nil, status.Errorf(codes.Internal, "stop the agent of %s: %v", volume, err)
		}
		d.mu.Lock()
		delete(d.agents, volume)
		d.mu.Unlock()
	}
	if err := d.wrappedUnstage(ctx, volume, p); err != nil {
		return nil, err
	}
	for _, f := range []string{p.staged(), p.ready()} {
		if err := os.Remove(f); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, status.Error(codes.Internal, err.Error())
		}
	}
	return &csi.NodeUnstageVolumeResponse{}, nil
}

// wrappedUnstage has the wrapped driver unpublish and unstage the block device. A volume
// it no longer knows has nothing left to undo.
func (d *Driver) wrappedUnstage(ctx context.Context, volume string, p paths) error {
	_, err := d.node.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: volume, TargetPath: p.device()})
	if err != nil && status.Code(err) != codes.NotFound {
		return err
	}
	stages, err := d.wrappedStages(ctx)
	if err != nil {
		return err
	}
	if stages {
		_, err := d.node.NodeUnstageVolume(ctx, &csi.NodeUnstageVolumeRequest{VolumeId: volume, StagingTargetPath: p.wrappedStaging()})
		if err != nil && status.Code(err) != codes.NotFound {
			return err
		}
	}
	// What the wrapped driver left; a mount left would make this fail, and the call be
	// repeated.
	for _, f := range []string{p.device(), p.wrappedStaging(), p.wrapped} {
		if err := os.Remove(f); err != nil && !errors.Is(err, os.ErrNotExist) {
			return status.Error(codes.Internal, err.Error())
		}
	}
	return nil
}

// NodePublishVolume binds the staged filesystem, or the ublk disk of a raw volume, at the
// target path.
func (d *Driver) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	volume, target, c := req.GetVolumeId(), req.GetTargetPath(), req.GetVolumeCapability()
	if _, err := d.paths(volume); err != nil {
		return nil, err
	}
	if target == "" || req.GetStagingTargetPath() == "" {
		return nil, status.Error(codes.InvalidArgument, "no target or staging target path")
	}
	if _, err := blockCapability(c); err != nil {
		return nil, err
	}
	defer d.lock(volume)()

	source := req.GetStagingTargetPath()
	if c.GetBlock() != nil {
		a := d.agent(volume)
		if a == nil || a.gone() {
			return nil, status.Errorf(codes.FailedPrecondition, "volume %s is not staged", volume)
		}
		disk, err := a.waitServed(ctx)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		source = blockDevice(disk)
		// The device is bound onto a file.
		if err := os.MkdirAll(filepath.Dir(target), 0o750); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		f, err := os.OpenFile(target, os.O_CREATE, 0o640)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		f.Close()
	} else if err := os.MkdirAll(target, 0o750); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if mounted, err := d.mounter.Interface.IsMountPoint(target); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	} else if mounted {
		return &csi.NodePublishVolumeResponse{}, nil
	}
	opts := []string{"bind"}
	if req.GetReadonly() {
		opts = append(opts, "ro")
	}
	if err := d.mounter.Mount(source, target, "", opts); err != nil {
		return nil, status.Errorf(codes.Internal, "bind %s at %s: %v", source, target, err)
	}
	return &csi.NodePublishVolumeResponse{}, nil
}

func (d *Driver) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	target := req.GetTargetPath()
	if req.GetVolumeId() == "" || target == "" {
		return nil, status.Error(codes.InvalidArgument, "no volume id or target path")
	}
	if err := mount.CleanupMountPoint(target, d.mounter, true); err != nil {
		return nil, status.Errorf(codes.Internal, "unmount %s: %v", target, err)
	}
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

// writeFile replaces the file at path with b, whole or not at all, and durably: what the
// node notes must outlive a crash of it. A keyframe lost would be noted again against a
// snapshot cut before, a restore forgotten be done again over a volume in use.
func writeFile(path string, b []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("replace %s: %w", path, err)
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
