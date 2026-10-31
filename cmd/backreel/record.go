package main

import (
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/Mbekenniche/backreel/internal/record"
	"github.com/Mbekenniche/backreel/internal/store"
)

func newRecordCmd(dir *string) *cobra.Command {
	var kubeconfig, kubecontext string
	opts := record.Options{
		KeyframeEvery: 10 * time.Minute,
		SegmentEvery:  5 * time.Second,
		Exclude:       record.DefaultExclude,
		StatusOnly:    record.DefaultStatusOnly,
	}
	cmd := &cobra.Command{
		Use:   "record",
		Short: "Watch every resource of the cluster and write each change to the history",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, name, err := restConfig(kubeconfig, kubecontext)
			if err != nil {
				return err
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			w, err := store.NewWriter(*dir)
			if err != nil {
				return err
			}
			r, err := record.New(cfg, w, opts, slog.Default())
			if err != nil {
				return err
			}
			slog.Info("recording", "context", name, "server", cfg.Host, "dir", *dir)
			return r.Run(ctx)
		},
	}
	f := cmd.Flags()
	f.StringVar(&kubeconfig, "kubeconfig", "", "path to the kubeconfig file")
	f.StringVar(&kubecontext, "context", "", "kubeconfig context of the cluster to record")
	f.DurationVar(&opts.KeyframeEvery, "keyframe-every", opts.KeyframeEvery, "interval between two complete states of each resource")
	f.DurationVar(&opts.SegmentEvery, "segment-every", opts.SegmentEvery, "interval after which the current segment is closed and readable")
	f.StringSliceVar(&opts.Exclude, "exclude", opts.Exclude, "resources never recorded, as name or name.group")
	f.StringSliceVar(&opts.StatusOnly, "skip-status-only", opts.StatusOnly, "resources whose status-only updates are not recorded")
	return cmd
}

// restConfig loads a kubeconfig the way kubectl does and names the context it uses.
func restConfig(kubeconfig, kubecontext string) (*rest.Config, string, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	rules.ExplicitPath = kubeconfig
	cc := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{CurrentContext: kubecontext})
	raw, err := cc.RawConfig()
	if err != nil {
		return nil, "", err
	}
	name := kubecontext
	if name == "" {
		name = raw.CurrentContext
	}
	cfg, err := cc.ClientConfig()
	if err != nil {
		return nil, "", err
	}
	// One list per resource at start: the default limits would make it crawl.
	cfg.QPS, cfg.Burst = 50, 100
	return cfg, name, nil
}
