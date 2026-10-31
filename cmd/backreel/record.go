package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/Mbekenniche/backreel/internal/record"
	"github.com/Mbekenniche/backreel/internal/remote"
	"github.com/Mbekenniche/backreel/internal/seal"
	"github.com/Mbekenniche/backreel/internal/store"
)

func newRecordCmd(g *globals) *cobra.Command {
	var kubeconfig, kubecontext, to string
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
			var bucket *remote.Bucket
			if to != "" {
				if bucket, err = remote.Open(to, g.endpoint); err != nil {
					return err
				}
				if lock, err := bucket.Lock(ctx); err != nil {
					slog.Warn("the history in the bucket can be deleted", "err", err)
				} else {
					slog.Info("the bucket keeps what it receives", "lock", lock)
				}
				seq, last, err := bucket.Last(ctx)
				if err != nil {
					return err
				}
				w.ContinueAfter(seq, last)
			}
			r, err := record.New(cfg, w, opts, slog.Default())
			if err != nil {
				return err
			}
			slog.Info("recording", "context", name, "server", cfg.Host, "dir", g.dir, "to", to)
			if bucket == nil {
				return r.Run(ctx)
			}

			shipping := make(chan struct{})
			go func() {
				defer close(shipping)
				ship(ctx, bucket, g.dir, opts.SegmentEvery)
			}()
			err = r.Run(ctx)
			<-shipping
			// The segments closed when the run stopped.
			final, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if _, serr := bucket.Ship(final, g.dir); serr != nil {
				err = errors.Join(err, fmt.Errorf("ship the last segments, left in %s: %w", g.dir, serr))
			}
			return err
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
	f.StringVar(&to, "to", "", "send each closed segment to s3://bucket/prefix, then remove it from --dir")
	return cmd
}

// ship sends the closed segments to the bucket at every tick until ctx is done. A
// segment that fails to go waits in dir for the next tick.
func ship(ctx context.Context, b *remote.Bucket, dir string, every time.Duration) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if _, err := b.Ship(ctx, dir); err != nil && ctx.Err() == nil {
				slog.Warn("shipping failed, retrying", "err", err)
			}
		}
	}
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
