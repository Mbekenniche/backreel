package main

import (
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func snapshot(name, claim string, ready bool, earliest string) unstructured.Unstructured {
	u := unstructured.Unstructured{Object: map[string]any{
		"spec":   map[string]any{"source": map[string]any{"persistentVolumeClaimName": claim}},
		"status": map[string]any{"readyToUse": ready},
	}}
	u.SetName(name)
	if earliest != "" {
		u.SetAnnotations(map[string]string{earliestAnnotation: earliest})
	}
	return u
}

func TestKeyframesOfAClaim(t *testing.T) {
	kfs := keyframesOf([]unstructured.Unstructured{
		snapshot("late", "data", true, "2026-10-31T14:00:00Z"),
		snapshot("early", "data", true, "2026-10-31T13:00:00Z"),
		snapshot("other", "logs", true, "2026-10-31T13:30:00Z"),
		snapshot("cutting", "data", false, "2026-10-31T13:40:00Z"),
		snapshot("plain", "data", true, ""),
	}, "data")
	if len(kfs) != 2 || kfs[0].name != "early" || kfs[1].name != "late" {
		t.Errorf("keyframes %v, want early then late: of the claim, ready, noted", kfs)
	}
}

func TestChooseTheLatestKeyframeThatRestores(t *testing.T) {
	t13 := time.Date(2026, 10, 31, 13, 0, 0, 0, time.UTC)
	kfs := []keyframe{{"early", t13}, {"late", t13.Add(time.Hour)}}
	for _, c := range []struct {
		at   time.Time
		want string
	}{
		{t13.Add(30 * time.Minute), "early"},
		{t13.Add(time.Hour), "late"},
		{t13.Add(2 * time.Hour), "late"},
	} {
		if kf, err := chooseKeyframe(kfs, c.at); err != nil || kf.name != c.want {
			t.Errorf("at %s: %v (%v), want %s", c.at, kf.name, err, c.want)
		}
	}
	if _, err := chooseKeyframe(kfs, t13.Add(-time.Second)); err == nil || !strings.Contains(err.Error(), "early") {
		t.Errorf("before the first keyframe: %v, want an error that names it", err)
	}
	if _, err := chooseKeyframe(nil, t13); err == nil {
		t.Error("no keyframe: no error")
	}
}

func TestRestoredClaimIsLikeItsSource(t *testing.T) {
	class, mode := "backreel", corev1.PersistentVolumeFilesystem
	src := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: "data", Annotations: map[string]string{"a": "b"}},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &class,
			VolumeMode:       &mode,
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{
				corev1.ResourceStorage: resource.MustParse("1Gi"),
			}},
			VolumeName: "pv-1",
		},
	}
	at := time.Date(2026, 10, 31, 14, 32, 7, 250e6, time.Local)
	pvc := restoredClaim(src, keyframe{name: "kf"}, at, "")
	if pvc.Name != "data-at-20261031-143207" || pvc.Namespace != "shop" {
		t.Errorf("claim %s/%s, want shop/data-at-20261031-143207", pvc.Namespace, pvc.Name)
	}
	if got := pvc.Annotations; len(got) != 1 || got[restoreAtAnnotation] != at.UTC().Format(time.RFC3339Nano) {
		t.Errorf("annotations %v, want only the instant, in UTC", got)
	}
	ds := pvc.Spec.DataSource
	if ds == nil || ds.Kind != "VolumeSnapshot" || ds.Name != "kf" || *ds.APIGroup != "snapshot.storage.k8s.io" {
		t.Errorf("data source %v, want the VolumeSnapshot kf", ds)
	}
	if *pvc.Spec.StorageClassName != class || *pvc.Spec.VolumeMode != mode || pvc.Spec.AccessModes[0] != corev1.ReadWriteOnce ||
		pvc.Spec.Resources.Requests.Storage().String() != "1Gi" || pvc.Spec.VolumeName != "" {
		t.Errorf("spec %+v, want that of the source, unbound", pvc.Spec)
	}
	if named := restoredClaim(src, keyframe{name: "kf"}, at, "before-the-bug"); named.Name != "before-the-bug" {
		t.Errorf("claim %s, want the name asked for", named.Name)
	}
}
