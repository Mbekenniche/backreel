package main

import (
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"github.com/Mbekenniche/backreel/internal/seal"
)

func newKeygenCmd() *cobra.Command {
	var output string
	cmd := &cobra.Command{
		Use:   "keygen -o FILE",
		Short: "Create the key pair that encrypts the Secrets in the history",
		Long: `Create the key pair that encrypts the Secrets in the history.

The private key goes to FILE, readable by its owner only; the public key is printed, for
backreel record --age-recipient. Keep FILE out of the cluster and out of the history:
without it, the recorded Secrets can be neither read nor restored. The format is the one
of age-keygen.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			pub, err := seal.Generate(output, time.Now())
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Private key written to %s.\nPublic key: %s\n", output, pub)
			return nil
		},
	}
	cmd.Flags().StringVarP(&output, "output", "o", "", "file to write the private key to; it must not exist")
	_ = cmd.MarkFlagRequired("output")
	return cmd
}
