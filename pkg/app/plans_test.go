package app

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
)

// uninstallInstance builds one Ready instance with a rendered set, a declared
// volume and one endpoint of each attribution class (C-122).
func uninstallInstance(t *testing.T) *v1beta1.Application {
	t.Helper()
	application := flowApplication(t, map[string]any{"mode": "desired"})
	application.ResourceVersion = "42"
	application.Spec.Volumes = []string{"data"}
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
		Rendered: []v1beta1.ObjectRef{
			{Group: "apps", Version: "v1", Kind: "Deployment", Namespace: "apps", Name: "web"},
			{Version: "v1", Kind: "Service", Namespace: "apps", Name: "web"},
		},
	}
	return application
}

// TestUninstallPreflight__SeparatesRemovedKeptAndUntouched covers KOSD-AC-102 /
// KOSD-TC-222: the preview names the managed objects the uninstall removes, the
// volumes it keeps and the resources it does not touch, and it reports the
// version it judged.
func TestUninstallPreflight__SeparatesRemovedKeptAndUntouched(t *testing.T) {
	application := uninstallInstance(t)
	endpoints := []ObservedEndpoint{
		{
			Ref:        v1beta1.ObjectRef{Group: api.Group, Version: "v1beta1", Kind: "Endpoint", Namespace: "default", Name: "web-entry"},
			TargetApp:  "web",
			Attributed: true,
		},
		{
			Ref:        v1beta1.ObjectRef{Group: api.Group, Version: "v1beta1", Kind: "Endpoint", Namespace: "default", Name: "manual-entry"},
			TargetApp:  "web",
			Attributed: false,
		},
		{
			Ref:        v1beta1.ObjectRef{Group: api.Group, Version: "v1beta1", Kind: "Endpoint", Namespace: "default", Name: "other"},
			TargetApp:  "other",
			Attributed: true,
		},
	}

	plan := PlanUninstall(application, endpoints)

	if plan.ResourceVersion != "42" {
		t.Fatalf("resource version = %q, want the version the plan judged", plan.ResourceVersion)
	}
	if len(plan.Workloads) != 2 {
		t.Fatalf("workloads = %+v, want the two rendered objects", plan.Workloads)
	}
	if len(plan.Volumes) != 1 || plan.Volumes[0].Name != "data" || plan.Volumes[0].Kind != "Volume" {
		t.Fatalf("volumes = %+v, want the retained volume declaration", plan.Volumes)
	}
	if len(plan.Adopted) != 1 || plan.Adopted[0].Name != "web-entry" {
		t.Fatalf("adopted = %+v, want the entry KOS took over", plan.Adopted)
	}
	if len(plan.Untouched) != 1 || plan.Untouched[0].Object.Name != "manual-entry" {
		t.Fatalf("untouched = %+v, want the entry KOS does not manage", plan.Untouched)
	}
	codes := map[string]bool{}
	for _, warning := range plan.Warnings {
		codes[warning.Code] = true
	}
	if !codes[UninstallWarningVolumesKept] {
		t.Fatalf("warnings = %+v, want %q", plan.Warnings, UninstallWarningVolumesKept)
	}
}

// TestUninstallPreflight__NamesABlockedUninstall covers KOSD-TC-222: a held
// uninstall reports the objects that hold it instead of an empty answer or a
// completed one.
func TestUninstallPreflight__NamesABlockedUninstall(t *testing.T) {
	application := uninstallInstance(t)
	application.Status.Phase = PhaseUninstalling
	application.Status.Uninstall = &v1beta1.UninstallStatus{
		BlockedSince: &metav1.Time{Time: application.CreationTimestamp.Time},
		Blocked: []v1beta1.ObjectRef{
			{Group: api.Group, Version: "v1beta1", Kind: "Application", Namespace: "default", Name: "consumer"},
		},
	}

	plan := PlanUninstall(application, nil)

	if len(plan.Blocked) != 1 || plan.Blocked[0].Name != "consumer" {
		t.Fatalf("blocked = %+v, want the object that holds the uninstall", plan.Blocked)
	}
	blocked := false
	for _, warning := range plan.Warnings {
		blocked = blocked || warning.Code == UninstallWarningBlocked
	}
	if !blocked {
		t.Fatalf("warnings = %+v, want %q", plan.Warnings, UninstallWarningBlocked)
	}
}
