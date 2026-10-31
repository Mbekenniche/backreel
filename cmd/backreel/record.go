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
	"github.com/Mbekenniche/backreel/internal/seal"
	"github.com/Mbekenniche/backreel/internal/store"
)

func newRecordCmd(g *globals) *cobra.Command {
	var kubeconfig, kubecontext string
	var recipients []string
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
			if opts.Recipients, err = seal.ParseRecipients(recipients); err != nil {
				return err
			}
			w, err := store.NewWriter(g.dir)
			if err != nil {
				return err
			}
			r, err := record.New(cfg, w, opts, slog.Default())
			if err != nil {
				return err
			}
			slog.Info("recording", "context", name, "server", cfg.Host, "dir", g.dir)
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
	f.StringSliceVar(&recipients, "age-recipient", nil, "public key the Secrets are encrypted for (age1…); without one, Secrets are not recorded")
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
