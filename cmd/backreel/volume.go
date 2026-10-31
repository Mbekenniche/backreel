package main

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

// The annotations the CSI driver of backreel reads and writes.
const (
	// restoreAtAnnotation, on a claim made from a keyframe, asks for its source volume as
	// it was at that instant.
	restoreAtAnnotation = "backreel.dev/restore-at"
	// earliestAnnotation, on a VolumeSnapshot, makes it a keyframe: the earliest instant
	// it restores.
	earliestAnnotation = "backreel.dev/earliest-instant"
)

var volumeSnapshots = schema.GroupVersionResource{Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshots"}

// keyframe is a VolumeSnapshot that restores its volume at any instant from earliest on.
type keyframe struct {
	name     string
	earliest time.Time
}

func newRestoreVolumeCmd() *cobra.Command {
	var namespace, at, name, kubeconfig, kubecontext string
	var apply bool
	cmd := &cobra.Command{
		Use:   "restore-volume CLAIM -n NAMESPACE --at TIME --context CONTEXT",
		Short: "Make a claim that holds the volume of CLAIM as it was at TIME",
		Long: `Make a claim that holds the volume of CLAIM as it was at TIME.

CLAIM is a claim of the CSI driver of backreel. Its VolumeSnapshots, taken while a pod
used it, are its keyframes: backreel picks the latest one that restores TIME and makes a
claim from it that asks for TIME. Its volume is brought back when a pod first uses it,
from the keyframe and the journal of CLAIM's volume. CLAIM itself is left as it is.

Nothing is written without --apply. The cluster must be named with --context or
--kubeconfig: a restore never falls back to the current context.`,
		Example: "  backreel restore-volume data -n shop --at 10m --context dev\n" +
			"  backreel restore-volume data -n shop --at 14:32:07 --context dev --apply",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if kubeconfig == "" && kubecontext == "" {
				return errors.New("restore-volume writes to a cluster: name it with --context or --kubeconfig")
			}
			now := time.Now()
			instant, err := parseTime(at, now)
			if err != nil {
				return err
			}
			if instant.After(now) {
				return fmt.Errorf("%s is in the future", instant.Local().Format(timeLayout))
			}
			cfg, contextName, err := restConfig(kubeconfig, kubecontext)
			if err != nil {
				return err
			}
			kube, err := kubernetes.NewForConfig(cfg)
			if err != nil {
				return err
			}
			dyn, err := dynamic.NewForConfig(cfg)
			if err != nil {
				return err
			}
			ctx, out := cmd.Context(), cmd.OutOrStdout()

			src, err := kube.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, args[0], metav1.GetOptions{})
			if err != nil {
				return err
			}
			snaps, err := dyn.Resource(volumeSnapshots).Namespace(namespace).List(ctx, metav1.ListOptions{})
			if err != nil {
				return fmt.Errorf("list the VolumeSnapshots: %w", err)
			}
			kf, err := chooseKeyframe(keyframesOf(snaps.Items, src.Name), instant)
			if err != nil {
				return fmt.Errorf("claim %s/%s: %w", namespace, src.Name, err)
			}
			pvc := restoredClaim(src, kf, instant, name)

			fmt.Fprintf(out, "Restore the volume of claim %s/%s as it was at %s\non context %s (%s)\n\n",
				namespace, src.Name, instant.Local().Format(timeLayout), contextName, cfg.Host)
			fmt.Fprintf(out, "Keyframe: VolumeSnapshot %s, restores from %s on\n", kf.name, kf.earliest.Local().Format(timeLayout))
			fmt.Fprintf(out, "Journal to replay: %s of writes\n", instant.Sub(kf.earliest).Round(time.Millisecond))
			fmt.Fprintf(out, "+ claim %s (%s)\n\n", pvc.Name, describeClaim(pvc))

			claims := kube.CoreV1().PersistentVolumeClaims(namespace)
			if _, err := claims.Create(ctx, pvc, metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}}); err != nil {
				return fmt.Errorf("the API server refuses the claim: %w", err)
			}
			fmt.Fprintln(out, "Server dry run: the claim is accepted.")
			if !apply {
				fmt.Fprintln(out, "Nothing was written. Add --apply to make the claim.")
				return nil
			}
			if _, err := claims.Create(ctx, pvc, metav1.CreateOptions{}); err != nil {
				return err
			}
			fmt.Fprintf(out, "Claim %s/%s made. Its volume is brought back when a pod first uses it.\n", namespace, pvc.Name)
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVarP(&namespace, "namespace", "n", "", "namespace of the claim")
	f.StringVar(&at, "at", "", "instant to restore: 2026-10-27T14:32:07Z, 14:32:07 or 10s")
	f.StringVar(&name, "name", "", "name of the new claim (default CLAIM-at-YYYYMMDD-HHMMSS)")
	f.StringVar(&kubeconfig, "kubeconfig", "", "path to the kubeconfig file of the cluster")
	f.StringVar(&kubecontext, "context", "", "kubeconfig context of the cluster")
	f.BoolVar(&apply, "apply", false, "make the claim once it is shown and checked")
	_ = cmd.MarkFlagRequired("namespace")
	_ = cmd.MarkFlagRequired("at")
	return cmd
}

// keyframesOf returns the keyframes of a claim among VolumeSnapshots, the earliest first.
// A snapshot not ready yet, or that the driver did not note, is none.
func keyframesOf(snaps []unstructured.Unstructured, claim string) []keyframe {
	var kfs []keyframe
	for _, s := range snaps {
		source, _, _ := unstructured.NestedString(s.Object, "spec", "source", "persistentVolumeClaimName")
		ready, _, _ := unstructured.NestedBool(s.Object, "status", "readyToUse")
		if source != claim || !ready || s.GetDeletionTimestamp() != nil {
			continue
		}
		earliest, err := time.Parse(time.RFC3339Nano, s.GetAnnotations()[earliestAnnotation])
		if err != nil {
			continue
		}
		kfs = append(kfs, keyframe{name: s.GetName(), earliest: earliest})
	}
	slices.SortFunc(kfs, func(a, b keyframe) int { return a.earliest.Compare(b.earliest) })
	return kfs
}

// chooseKeyframe returns the latest keyframe that restores the instant: it leaves the
// least journal to replay.
func chooseKeyframe(kfs []keyframe, at time.Time) (keyframe, error) {
	if len(kfs) == 0 {
		return keyframe{}, errors.New("no keyframe: take a VolumeSnapshot of it while a pod uses it")
	}
	for i := len(kfs) - 1; i >= 0; i-- {
		if !kfs[i].earliest.After(at) {
			return kfs[i], nil
		}
	}
	return keyframe{}, fmt.Errorf("its first keyframe, %s, restores from %s on: nothing before it",
		kfs[0].name, kfs[0].earliest.Local().Format(timeLayout))
}

// restoredClaim returns a claim like src, made from the keyframe, that asks for the
// volume of src as it was at the instant.
func restoredClaim(src *corev1.PersistentVolumeClaim, kf keyframe, at time.Time, name string) *corev1.PersistentVolumeClaim {
	if name == "" {
		name = src.Name + "-at-" + at.Local().Format("20060102-150405")
	}
	group := volumeSnapshots.Group
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   src.Namespace,
			Annotations: map[string]string{restoreAtAnnotation: at.UTC().Format(time.RFC3339Nano)},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: src.Spec.StorageClassName,
			AccessModes:      src.Spec.AccessModes,
			VolumeMode:       src.Spec.VolumeMode,
			Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{
				corev1.ResourceStorage: src.Spec.Resources.Requests[corev1.ResourceStorage],
			}},
			DataSource: &corev1.TypedLocalObjectReference{APIGroup: &group, Kind: "VolumeSnapshot", Name: kf.name},
		},
	}
}

func describeClaim(pvc *corev1.PersistentVolumeClaim) string {
	size := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
	parts := []string{size.String()}
	if c := pvc.Spec.StorageClassName; c != nil {
		parts = append(parts, "class "+*c)
	}
	for _, m := range pvc.Spec.AccessModes {
		parts = append(parts, string(m))
	}
	if m := pvc.Spec.VolumeMode; m != nil {
		parts = append(parts, string(*m))
	}
	return strings.Join(parts, ", ")
}
