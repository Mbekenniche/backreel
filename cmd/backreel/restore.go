package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"k8s.io/client-go/dynamic"

	"github.com/Mbekenniche/backreel/internal/restore"
	"github.com/Mbekenniche/backreel/internal/timeline"
)

func newRestoreCmd(dir *string) *cobra.Command {
	var namespace, at, kubeconfig, kubecontext string
	var apply, yes, prune bool
	cmd := &cobra.Command{
		Use:   "restore -n NAMESPACE --at TIME --context CONTEXT",
		Short: "Bring a namespace back to how it was at TIME",
		Long: `Bring a namespace back to how it was at TIME.

backreel recreates the objects people create, as they were, in the order they depend on
each other; the controllers rebuild the rest (ReplicaSets, Pods). It first shows the plan
and has the API server check every change without storing it. Nothing is written without
--apply, and then only after a typed yes.

The cluster must be named with --context or --kubeconfig: a restore never falls back to
the current context.`,
		Example: "  backreel restore -n prod --at 10s --context dev\n  backreel restore -n prod --at 14:32:07 --context dev --apply",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if kubeconfig == "" && kubecontext == "" {
				return errors.New("restore writes to a cluster: name it with --context or --kubeconfig")
			}
			instant, err := parseTime(at, time.Now())
			if err != nil {
				return err
			}
			tl, err := timeline.Load(*dir)
			if err != nil {
				return err
			}
			cfg, name, err := restConfig(kubeconfig, kubecontext)
			if err != nil {
				return err
			}
			dyn, err := dynamic.NewForConfig(cfg)
			if err != nil {
				return err
			}
			ctx := cmd.Context()
			out, errOut := cmd.OutOrStdout(), cmd.ErrOrStderr()

			plan, err := restore.Build(ctx, dyn, tl.At(instant), namespace, prune)
			if err != nil {
				return err
			}
			fmt.Fprintf(out, "Restore namespace %s as it was at %s\non context %s (%s)\n\n", namespace, instant.Local().Format(timeLayout), name, cfg.Host)
			if err := printPlan(out, plan); err != nil {
				return err
			}
			if plan.Changes() == 0 {
				fmt.Fprintln(out, "\nNothing to restore.")
				return nil
			}

			fmt.Fprintln(out)
			if err := plan.Apply(ctx, dyn, true, nil); err != nil {
				return fmt.Errorf("the API server refuses part of the plan:\n%w", err)
			}
			if plan.NewNamespace() {
				fmt.Fprintln(out, "Server dry run: the namespace can be created; its objects are checked when they are applied.")
			} else {
				fmt.Fprintf(out, "Server dry run: the %d changes are accepted.\n", plan.Changes())
			}
			if !apply {
				fmt.Fprintln(out, "Nothing was written. Add --apply to restore.")
				return nil
			}
			if !yes && !confirm(cmd.InOrStdin(), errOut, plan, name) {
				return errors.New("restore cancelled")
			}
			err = plan.Apply(ctx, dyn, false, func(st restore.Step, err error) {
				if err != nil {
					fmt.Fprintf(out, "  failed   %s %s: %v\n", st.Kind, st.Key.Name, err)
					return
				}
				fmt.Fprintf(out, "  %-8s %s %s\n", done(st.Action), st.Kind, st.Key.Name)
			})
			if err != nil {
				return fmt.Errorf("the restore is incomplete:\n%w", err)
			}
			fmt.Fprintf(out, "Namespace %s restored as it was at %s.\n", namespace, instant.Local().Format(timeLayout))
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVarP(&namespace, "namespace", "n", "", "namespace to restore")
	f.StringVar(&at, "at", "", "instant to restore: 2026-10-27T14:32:07Z, 14:32:07 or 10s")
	f.StringVar(&kubeconfig, "kubeconfig", "", "path to the kubeconfig file of the cluster")
	f.StringVar(&kubecontext, "context", "", "kubeconfig context of the cluster")
	f.BoolVar(&apply, "apply", false, "write the changes once the plan is shown and checked")
	f.BoolVar(&yes, "yes", false, "with --apply, do not ask for a typed yes")
	f.BoolVar(&prune, "prune", false, "delete the objects created after TIME instead of keeping them")
	_ = cmd.MarkFlagRequired("namespace")
	_ = cmd.MarkFlagRequired("at")
	return cmd
}

func printPlan(w io.Writer, p *restore.Plan) error {
	unchanged := 0
	for _, st := range p.Steps {
		mark, what := "", ""
		switch st.Action {
		case restore.Unchanged:
			unchanged++
			continue
		case restore.Create:
			mark = "+"
		case restore.Update:
			mark = "~"
		case restore.Keep:
			mark, what = "?", "exists now, not then: kept (--prune deletes it)"
		case restore.Delete:
			mark, what = "-", "exists now, not then"
		}
		if st.Note != "" {
			what = st.Note
		}
		line := fmt.Sprintf("%s %-9s %-22s %s  %s", mark, st.Action, st.Kind, st.Key.Name, what)
		fmt.Fprintln(w, strings.TrimRight(line, " "))
		if st.Action == restore.Update {
			now, err := restore.Prepare(st.Live, st.Kind).MarshalJSON()
			if err != nil {
				return err
			}
			then, err := st.Desired.MarshalJSON()
			if err != nil {
				return err
			}
			d, err := unifiedDiff(now, then, "now", "then")
			if err != nil {
				return err
			}
			fmt.Fprint(w, indent(d, "    "))
		}
	}
	if unchanged > 0 {
		fmt.Fprintf(w, "= %d object(s) already as they were\n", unchanged)
	}
	if len(p.Owned) > 0 {
		var parts []string
		for _, kind := range slices.Sorted(maps.Keys(p.Owned)) {
			parts = append(parts, fmt.Sprintf("%d %s", p.Owned[kind], kind))
		}
		fmt.Fprintf(w, "Left to their controllers: %s\n", strings.Join(parts, ", "))
	}
	if len(p.Unknown) > 0 {
		fmt.Fprintf(w, "Warning: the history does not know %d resource(s) at that instant; their objects are left as they are: %s\n",
			len(p.Unknown), summarize(p.Unknown))
	}
	if len(p.GitOps) > 0 {
		fmt.Fprintf(w, "Warning: Argo CD or Flux manages %d of these objects: suspend their sync first, or they may undo the restore.\n", len(p.GitOps))
	}
	return nil
}

func confirm(in io.Reader, out io.Writer, p *restore.Plan, context string) bool {
	fmt.Fprintf(out, "\n%d change(s) to namespace %s on context %s. Type yes to apply: ", p.Changes(), p.Namespace, context)
	line, _ := bufio.NewReader(in).ReadString('\n')
	return strings.TrimSpace(line) == "yes"
}

func done(a restore.Action) string {
	switch a {
	case restore.Create:
		return "created"
	case restore.Update:
		return "updated"
	case restore.Delete:
		return "deleted"
	}
	return string(a)
}

func indent(s, prefix string) string {
	lines := strings.SplitAfter(s, "\n")
	for i, l := range lines {
		if l != "" {
			lines[i] = prefix + l
		}
	}
	return strings.Join(lines, "")
}
