// Command backreel records a Kubernetes cluster and shows it as it was at any second.
package main

import (
	"os"

	"github.com/spf13/cobra"
)

func main() {
	if err := newRootCmd().Execute(); err != nil {
		os.Exit(1)
	}
}

func newRootCmd() *cobra.Command {
	var dir string
	root := &cobra.Command{
		Use:          "backreel",
		Short:        "Restore a Kubernetes cluster as it was at any second",
		SilenceUsage: true,
	}
	root.PersistentFlags().StringVar(&dir, "dir", "backreel-history", "directory of the history")
	root.AddCommand(newRecordCmd(&dir), newHistoryCmd(&dir), newAtCmd(&dir), newDiffCmd(&dir), newRestoreCmd(&dir))
	return root
}
