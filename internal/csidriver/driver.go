// Package csidriver is a CSI driver that wraps another one. The volumes are those of the
// wrapped driver, asked for as block devices. On the node, an agent serves a ublk disk
// over each such device and journals every write to it; that disk is what the pods get,
// formatted and mounted, or raw.
package csidriver

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/mount-utils"
	"k8s.io/utils/exec"

	"github.com/Mbekenniche/backreel/internal/remote"
)

// Config is what the driver is told at start.
type Config struct {
	// Name is the name the driver registers under.
	Name    string
	Version string
	// Wrapped is the endpoint of the wrapped driver, such as unix:///wrapped/csi.sock.
	Wrapped string
	// Node serves the node service, which runs the agents.
	Node bool
	// Agent is the backreel-agent binary, Replay the backreel-replay one.
	Agent  string
	Replay string
	// StateDir holds a directory per volume staged on the node: its journal, and what it
	// takes to find its disk again after a restart.
	StateDir string
	// WrappedDir is where the wrapped driver puts the block devices it publishes to this
	// driver. The wrapped driver must see it at the same path.
	WrappedDir string
	// To is the s3://bucket/prefix the node ships the journals to; empty, they stay on
	// the node.
	To string
	// S3Endpoint is the endpoint of the bucket; empty, it comes from the environment.
	S3Endpoint string
	// ControlListen is the address the node answers the controller on, about keyframes.
	ControlListen string
	// The controller finds the node plugins in PluginNamespace by PluginSelector, and
	// reaches them on ControlPort.
	PluginNamespace string
	PluginSelector  string
	ControlPort     string
}

// Driver serves the identity, controller and node services of backreel.
type Driver struct {
	csi.UnimplementedIdentityServer
	csi.UnimplementedControllerServer
	csi.UnimplementedNodeServer

	cfg        Config
	conn       *grpc.ClientConn
	identity   csi.IdentityClient
	controller csi.ControllerClient
	node       csi.NodeClient
	mounter    *mount.SafeFormatAndMount
	bucket     *remote.Bucket
	// kube and dyn reach the cluster, for the controller to find the node of a volume
	// and its VolumeSnapshots.
	kube kubernetes.Interface
	dyn  dynamic.Interface

	mu     sync.Mutex
	locks  map[string]*sync.Mutex
	agents map[string]*agent
}

// New connects to the wrapped driver. On the node, it also starts the agents of the
// volumes staged before a restart again, taking their disks over.
func New(cfg Config) (*Driver, error) {
	conn, err := grpc.NewClient(cfg.Wrapped, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("wrapped driver %s: %w", cfg.Wrapped, err)
	}
	d := newDriver(cfg, conn)
	if !cfg.Node {
		rc, err := rest.InClusterConfig()
		if err == nil {
			d.kube, err = kubernetes.NewForConfig(rc)
		}
		if err == nil {
			d.dyn, err = dynamic.NewForConfig(rc)
		}
		if err != nil {
			conn.Close()
			return nil, fmt.Errorf("the cluster, to find the node of a volume: %w", err)
		}
	}
	if cfg.Node && cfg.To != "" {
		if d.bucket, err = remote.Open(cfg.To, cfg.S3Endpoint); err != nil {
			conn.Close()
			return nil, err
		}
	}
	if cfg.Node {
		if err := loadUblk(); err != nil {
			conn.Close()
			return nil, err
		}
		if err := d.takeOver(); err != nil {
			conn.Close()
			return nil, err
		}
	}
	return d, nil
}

func newDriver(cfg Config, conn *grpc.ClientConn) *Driver {
	return &Driver{
		cfg:        cfg,
		conn:       conn,
		identity:   csi.NewIdentityClient(conn),
		controller: csi.NewControllerClient(conn),
		node:       csi.NewNodeClient(conn),
		mounter:    mount.NewSafeFormatAndMount(mount.New(""), exec.New()),
		locks:      map[string]*sync.Mutex{},
		agents:     map[string]*agent{},
	}
}

// Serve answers on the unix socket of endpoint until ctx ends. The agents keep running:
// they serve disks in use.
func (d *Driver) Serve(ctx context.Context, endpoint string) error {
	sock, ok := strings.CutPrefix(endpoint, "unix://")
	if !ok {
		return fmt.Errorf("%q is not a unix:// endpoint", endpoint)
	}
	// The socket of the previous run would make listening fail.
	if err := os.Remove(sock); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	l, err := net.Listen("unix", sock)
	if err != nil {
		return err
	}
	s := grpc.NewServer(grpc.UnaryInterceptor(logCalls))
	csi.RegisterIdentityServer(s, d)
	csi.RegisterControllerServer(s, d)
	if d.cfg.Node {
		csi.RegisterNodeServer(s, d)
	}
	go func() {
		<-ctx.Done()
		s.Stop()
	}()
	if d.bucket != nil {
		if lock, err := d.bucket.Lock(ctx); err != nil {
			slog.Warn("the journals can be deleted from the bucket", "to", d.cfg.To, "err", err)
		} else {
			slog.Info("shipping the journals", "to", d.cfg.To, "protection", lock)
		}
		go newShipper(d.bucket, filepath.Join(d.cfg.StateDir, "volumes")).run(ctx, 5*time.Second)
	}
	if d.cfg.Node && d.cfg.ControlListen != "" {
		hs := &http.Server{Addr: d.cfg.ControlListen, Handler: d.controlHandler(), ReadHeaderTimeout: 10 * time.Second}
		go func() {
			if err := hs.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				slog.Error("control endpoint", "listen", d.cfg.ControlListen, "err", err)
			}
		}()
		go func() {
			<-ctx.Done()
			hs.Close()
		}()
	}
	slog.Info("serving", "driver", d.cfg.Name, "endpoint", endpoint, "wrapped", d.cfg.Wrapped, "node", d.cfg.Node)
	err = s.Serve(l)
	d.conn.Close()
	return err
}

// quiet are the calls the CO repeats all the time, logged only when they fail.
var quiet = map[string]bool{
	"Probe": true, "GetPluginInfo": true, "GetPluginCapabilities": true,
	"ControllerGetCapabilities": true, "NodeGetCapabilities": true,
}

// logCalls logs each call, without its request: that may hold secrets.
func logCalls(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	start := time.Now()
	resp, err := handler(ctx, req)
	method := path.Base(info.FullMethod)
	attrs := []any{"method", method, "took", time.Since(start)}
	if v, ok := req.(interface{ GetVolumeId() string }); ok && v.GetVolumeId() != "" {
		attrs = append(attrs, "volume", v.GetVolumeId())
	}
	switch {
	case err != nil:
		slog.Error("call failed", append(attrs, "err", err)...)
	case !quiet[method]:
		slog.Info("call", attrs...)
	}
	return resp, err
}

func (d *Driver) GetPluginInfo(context.Context, *csi.GetPluginInfoRequest) (*csi.GetPluginInfoResponse, error) {
	return &csi.GetPluginInfoResponse{Name: d.cfg.Name, VendorVersion: d.cfg.Version}, nil
}

// GetPluginCapabilities keeps the services of the wrapped driver that this one relays:
// the controller and the topology of the volumes. A ublk disk has the size it had when
// its agent started, so volumes do not expand.
func (d *Driver) GetPluginCapabilities(ctx context.Context, req *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error) {
	resp, err := d.identity.GetPluginCapabilities(ctx, req)
	if err != nil {
		return nil, err
	}
	var caps []*csi.PluginCapability
	for _, c := range resp.GetCapabilities() {
		switch c.GetService().GetType() {
		case csi.PluginCapability_Service_CONTROLLER_SERVICE, csi.PluginCapability_Service_VOLUME_ACCESSIBILITY_CONSTRAINTS:
			caps = append(caps, c)
		}
	}
	return &csi.GetPluginCapabilitiesResponse{Capabilities: caps}, nil
}

// Probe is ready when the wrapped driver is.
func (d *Driver) Probe(ctx context.Context, req *csi.ProbeRequest) (*csi.ProbeResponse, error) {
	return d.identity.Probe(ctx, req)
}
