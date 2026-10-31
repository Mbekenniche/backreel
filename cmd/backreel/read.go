package main

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/pmezard/go-difflib/difflib"
	"github.com/spf13/cobra"
	"sigs.k8s.io/yaml"

	"github.com/Mbekenniche/backreel/internal/store"
	"github.com/Mbekenniche/backreel/internal/timeline"
)

const timeLayout = "2006-01-02 15:04:05.000"

func newHistoryCmd(g *globals) *cobra.Command {
	var namespace string
	var since time.Duration
	cmd := &cobra.Command{
		Use:     "history TYPE/NAME",
		Short:   "Show every change of one object",
		Example: "  backreel history deploy/api -n prod --since 1h",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			alias, name, ok := strings.Cut(args[0], "/")
			if !ok {
				return fmt.Errorf("expected TYPE/NAME, got %q", args[0])
			}
			tl, err := g.load(cmd.Context())
			if err != nil {
				return err
			}
			rt, err := timeline.ResolveType(tl.Types(), alias)
			if err != nil {
				return err
			}
			k := timeline.Key{Resource: rt.ID, Name: name}
			if rt.Namespaced {
				k.Namespace = namespace
			}
			var entries []timeline.Entry
			for _, e := range tl.History(k) {
				if since == 0 || time.Since(e.Time) <= since || (e.Type == store.Gap && time.Since(e.Gap.To) <= since) {
					entries = append(entries, e)
				}
			}
			out := cmd.OutOrStdout()
			if len(entries) == 0 {
				fmt.Fprintf(out, "No history for %s %s.\n", rt.Kind, describe(k))
				return nil
			}
			tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
			fmt.Fprintln(tw, "TIME\tEVENT\tVERSION\tCHANGED")
			for _, e := range entries {
				switch e.Type {
				case store.Gap:
					fmt.Fprintf(tw, "%s\tGAP\t\tunknown until %s\n", e.Time.Local().Format(timeLayout), e.Gap.To.Local().Format(timeLayout))
				case store.Snapshot:
					what := "present when recording started"
					if len(e.Changed) > 0 {
						what = "changed while unrecorded: " + summarize(e.Changed)
					}
					fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", e.Time.Local().Format(timeLayout), e.Type, e.RV, what)
				default:
					what := summarize(e.Changed)
					if e.Sealed && e.Type == store.Modified {
						what = "encrypted: give --age-identity to see what changed"
					}
					fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", e.Time.Local().Format(timeLayout), e.Type, e.RV, what)
				}
			}
			return tw.Flush()
		},
	}
	cmd.Flags().StringVarP(&namespace, "namespace", "n", "default", "namespace of the object")
	cmd.Flags().DurationVar(&since, "since", 0, "show only what happened in this last duration")
	return cmd
}

func newAtCmd(g *globals) *cobra.Command {
	var namespace, output string
	cmd := &cobra.Command{
		Use:     "at TIME",
		Short:   "Show the objects as they were at TIME",
		Long:    "Show the objects as they were at TIME: 2026-10-27T14:32:07Z, 14:32:07 (today, local time) or 10s (ten seconds ago).",
		Example: "  backreel at 14:32:07 -n prod\n  backreel at 10s -n prod -o yaml",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			at, err := parseTime(args[0], time.Now())
			if err != nil {
				return err
			}
			tl, err := g.load(cmd.Context())
			if err != nil {
				return err
			}
			s := tl.At(at)
			warnUnknown(cmd.ErrOrStderr(), s)
			out := cmd.OutOrStdout()
			keys := s.Select(namespace)
			warnSealed(cmd.ErrOrStderr(), s, keys)
			switch output {
			case "yaml":
				for _, k := range keys {
					y, err := yaml.JSONToYAML(timeline.Clean(s.Objects[k], true))
					if err != nil {
						return err
					}
					fmt.Fprint(out, "---\n")
					if s.Sealed[k] {
						fmt.Fprint(out, "# encrypted: give --age-identity to read it\n")
					}
					fmt.Fprintf(out, "%s", y)
				}
				return nil
			case "table":
				tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
				fmt.Fprintln(tw, "KIND\tNAMESPACE\tNAME\tVERSION")
				for _, k := range keys {
					fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", s.Types[k.Resource].Kind, k.Namespace, k.Name, resourceVersion(s.Objects[k]))
				}
				return tw.Flush()
			}
			return fmt.Errorf("unknown output %q: use table or yaml", output)
		},
	}
	cmd.Flags().StringVarP(&namespace, "namespace", "n", "", "show only this namespace (default: every object)")
	cmd.Flags().StringVarP(&output, "output", "o", "table", "table or yaml")
	return cmd
}

func newDiffCmd(g *globals) *cobra.Command {
	var namespace string
	cmd := &cobra.Command{
		Use:     "diff FROM TO",
		Short:   "Show what changed between two instants",
		Long:    "Show what changed between two instants: the objects created or deleted, and a diff of the others, leaving out the status and the metadata the API server maintains.",
		Example: "  backreel diff 14:30:00 14:32:07 -n prod",
		Args:    cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			now := time.Now()
			from, err := parseTime(args[0], now)
			if err != nil {
				return err
			}
			to, err := parseTime(args[1], now)
			if err != nil {
				return err
			}
			tl, err := g.load(cmd.Context())
			if err != nil {
				return err
			}
			a, b := tl.At(from), tl.At(to)
			warnUnknown(cmd.ErrOrStderr(), a)
			warnUnknown(cmd.ErrOrStderr(), b)
			out := cmd.OutOrStdout()
			changes := timeline.Diff(a, b, namespace)
			if len(changes) == 0 {
				fmt.Fprintln(out, "No change.")
				return nil
			}
			for _, c := range changes {
				kind := b.Types[c.Key.Resource].Kind
				if kind == "" {
					kind = a.Types[c.Key.Resource].Kind
				}
				switch {
				case c.Before == nil:
					fmt.Fprintf(out, "+ %s %s (created)\n", kind, describe(c.Key))
					continue
				case c.After == nil:
					fmt.Fprintf(out, "- %s %s (deleted)\n", kind, describe(c.Key))
					continue
				}
				if c.Sealed {
					fmt.Fprintf(out, "~ %s %s (encrypted: give --age-identity to see the change)\n", kind, describe(c.Key))
					continue
				}
				fmt.Fprintf(out, "~ %s %s\n", kind, describe(c.Key))
				d, err := unifiedDiff(c.Before, c.After, "at "+args[0], "at "+args[1])
				if err != nil {
					return err
				}
				fmt.Fprintln(out, d)
			}
			return nil
		},
	}
	cmd.Flags().StringVarP(&namespace, "namespace", "n", "", "compare only this namespace (default: every object)")
	return cmd
}

func unifiedDiff(before, after json.RawMessage, from, to string) (string, error) {
	var a, b []byte
	var err error
	if before != nil {
		if a, err = yaml.JSONToYAML(before); err != nil {
			return "", err
		}
	}
	if after != nil {
		if b, err = yaml.JSONToYAML(after); err != nil {
			return "", err
		}
	}
	return difflib.GetUnifiedDiffString(difflib.UnifiedDiff{
		A:        difflib.SplitLines(string(a)),
		B:        difflib.SplitLines(string(b)),
		FromFile: from,
		ToFile:   to,
		Context:  3,
	})
}

func warnUnknown(w io.Writer, s timeline.State) {
	if len(s.Unknown) == 0 {
		return
	}
	fmt.Fprintf(w, "Warning: at %s, the history does not know %d resource(s), not recorded yet or inside a gap: %s\n",
		s.At.Local().Format(timeLayout), len(s.Unknown), summarize(s.Unknown))
}

func warnSealed(w io.Writer, s timeline.State, keys []timeline.Key) {
	n := 0
	for _, k := range keys {
		if s.Sealed[k] {
			n++
		}
	}
	if n > 0 {
		fmt.Fprintf(w, "Note: %d object(s) are encrypted; give --age-identity to read them.\n", n)
	}
}

func describe(k timeline.Key) string {
	if k.Namespace == "" {
		return k.Name
	}
	return k.Namespace + "/" + k.Name
}

func resourceVersion(raw json.RawMessage) string {
	var o struct {
		Metadata struct {
			ResourceVersion string `json:"resourceVersion"`
		} `json:"metadata"`
	}
	_ = json.Unmarshal(raw, &o)
	return o.Metadata.ResourceVersion
}

// summarize shows the first few items of a list and counts the rest.
func summarize(items []string) string {
	const shown = 4
	if len(items) <= shown {
		return strings.Join(items, ", ")
	}
	return fmt.Sprintf("%s and %d more", strings.Join(items[:shown], ", "), len(items)-shown)
}
