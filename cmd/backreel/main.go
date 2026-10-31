// Command backreel records a Kubernetes cluster and shows it as it was at any second.
package main

import (
	"os"

	"github.com/spf13/cobra"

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
	f.StringVar(&g.identity, "age-identity", os.Getenv("BACKREEL_AGE_IDENTITY"),
		"private key file that decrypts the Secrets (default $BACKREEL_AGE_IDENTITY)")
	root.AddCommand(newRecordCmd(g), newHistoryCmd(g), newAtCmd(g), newDiffCmd(g), newRestoreCmd(g), newKeygenCmd())
	return root
}

// load reads the history, decrypting the Secrets when a private key is given.
func (g *globals) load() (*timeline.Timeline, error) {
	if g.identity == "" {
		return timeline.Load(g.dir, nil)
	}
	ids, err := seal.LoadIdentities(g.identity)
	if err != nil {
		return nil, err
	}
	return timeline.Load(g.dir, ids)
}
