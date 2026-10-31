// Command backreel records a Kubernetes cluster and shows it as it was at any second.
package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/spf13/cobra"

	"github.com/Mbekenniche/backreel/internal/remote"
	"github.com/Mbekenniche/backreel/internal/seal"
	"github.com/Mbekenniche/backreel/internal/timeline"
)

func main() {
	if err := newRootCmd().Execute(); err != nil {
		os.Exit(1)
	}
}

// globals holds the flags every command shares.
type globals struct {
	dir      string
	from     string
	endpoint string
	identity string
}

func newRootCmd() *cobra.Command {
	g := &globals{}
	root := &cobra.Command{
		Use:          "backreel",
		Short:        "Restore a Kubernetes cluster as it was at any second",
		SilenceUsage: true,
	}
	f := root.PersistentFlags()
	f.StringVar(&g.dir, "dir", "backreel-history", "directory of the history")
	f.StringVar(&g.from, "from", "", "read the history from s3://bucket/prefix instead of --dir")
	f.StringVar(&g.endpoint, "s3-endpoint", "", "S3 endpoint URL (default $AWS_ENDPOINT_URL_S3, $AWS_ENDPOINT_URL, or AWS)")
	f.StringVar(&g.identity, "age-identity", os.Getenv("BACKREEL_AGE_IDENTITY"),
		"private key file that decrypts the Secrets (default $BACKREEL_AGE_IDENTITY)")
	root.AddCommand(newRecordCmd(g), newHistoryCmd(g), newAtCmd(g), newDiffCmd(g), newRestoreCmd(g), newRestoreVolumeCmd(), newKeygenCmd())
	return root
}

// load reads the history, from --dir or from the bucket of --from, decrypting the
// Secrets when a private key is given.
func (g *globals) load(ctx context.Context) (*timeline.Timeline, error) {
	dir := g.dir
	if g.from != "" {
		b, err := remote.Open(g.from, g.endpoint)
		if err != nil {
			return nil, err
		}
		if dir, err = b.CacheDir(); err != nil {
			return nil, err
		}
		n, err := b.Sync(ctx, dir)
		if err != nil {
			return nil, err
		}
		slog.Debug("history synced", "from", g.from, "new segments", n, "cache", dir)
	}
	if g.identity == "" {
		return timeline.Load(dir, nil)
	}
	ids, err := seal.LoadIdentities(g.identity)
	if err != nil {
		return nil, err
	}
	return timeline.Load(dir, ids)
}
