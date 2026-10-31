// Command backreel-csi is the CSI driver of backreel. It wraps another CSI driver: the
// volumes are block devices of the wrapped driver, and on the node each one is served
// through a ublk disk whose agent journals every write.
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Mbekenniche/backreel/internal/csidriver"
)

// version is set at build time, with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	var cfg csidriver.Config
	endpoint := flag.String("endpoint", "unix:///csi/csi.sock", "socket this driver answers on")
	flag.StringVar(&cfg.Name, "driver-name", "csi.backreel.dev", "name the driver registers under")
	flag.StringVar(&cfg.Wrapped, "wrapped-endpoint", "unix:///wrapped/csi.sock", "socket of the wrapped CSI driver")
	flag.BoolVar(&cfg.Node, "node", false, "serve the node service, which runs an agent per staged volume")
	flag.StringVar(&cfg.Agent, "agent", "backreel-agent", "backreel-agent binary")
	flag.StringVar(&cfg.Replay, "replay", "backreel-replay", "backreel-replay binary, that restores a volume (node)")
	flag.StringVar(&cfg.StateDir, "state-dir", "/var/lib/backreel", "where the node keeps the journal of each volume")
	flag.StringVar(&cfg.WrappedDir, "wrapped-dir", "/var/lib/kubelet/plugins/csi.backreel.dev/wrapped",
		"where the wrapped driver publishes its block devices to this one; it must see it at the same path")
	flag.StringVar(&cfg.To, "to", "", "ship the journals to s3://bucket/prefix (node)")
	flag.StringVar(&cfg.S3Endpoint, "s3-endpoint", "", "S3 endpoint URL (default $AWS_ENDPOINT_URL_S3, $AWS_ENDPOINT_URL, or AWS)")
	flag.StringVar(&cfg.ControlListen, "control-listen", ":9811", "address the node answers the controller on, about keyframes (node)")
	flag.StringVar(&cfg.PluginNamespace, "plugin-namespace", os.Getenv("POD_NAMESPACE"), "namespace of the node plugins (controller; default $POD_NAMESPACE)")
	flag.StringVar(&cfg.PluginSelector, "plugin-selector", "app=backreel-csi-node", "label selector of the node plugins (controller)")
	flag.StringVar(&cfg.ControlPort, "control-port", "9811", "port the node plugins answer the controller on (controller)")
	flag.Parse()
	cfg.Version = version

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	d, err := csidriver.New(cfg)
	if err == nil {
		err = d.Serve(ctx, *endpoint)
	}
	if err != nil {
		slog.Error("backreel-csi", "err", err)
		os.Exit(1)
	}
}
