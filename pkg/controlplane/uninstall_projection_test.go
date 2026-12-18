package controlplane

import (
	"context"
	"strings"
	"testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
)

// blockerAuthorizer answers extension-class reads from a deny set; kernel
// objects carry no per-object read rule in this fixture.
type blockerAuthorizer struct {
	hidden map[string]bool
}

func (a blockerAuthorizer) Decide(_ context.Context, request Request) (Grant, error) {
	if request.Ref.Group == api.Group {
		return Grant{}, nil
	}
	if a.hidden[request.Ref.Group+"/"+request.Ref.Kind+"/"+request.Ref.Namespace+"/"+request.Ref.Name] {
		return Grant{}, ErrHidden
	}
	return Grant{}, nil
}

// TestProjectUninstallBlockers__keeps_only_readable_details_and_one_merged_reason
// pins KOSD-C-33: the authoritative list stays complete for the uninstall gate,
// while the session projection keeps readable entries and replaces every hidden
// extension or desktop entry with its one merged reason, carrying no hidden
// identifier or count.
func TestProjectUninstallBlockers__keeps_only_readable_details_and_one_merged_reason(t *testing.T) {
	blockers := []v1beta1.ObjectRef{
		{Group: "widgets.example.test", Kind: "Widget", Namespace: "apps", Name: "visible-widget"},
		{Group: "widgets.example.test", Kind: "Gadget", Namespace: "apps", Name: "hidden-gadget"},
		{Group: DesktopEntryGroup, Kind: DesktopEntryKind, Namespace: "apps", Name: "hidden-entry"},
		{Group: api.Group, Kind: "Deployment", Namespace: "apps", Name: "downstream"},
	}
	authorizer := blockerAuthorizer{hidden: map[string]bool{
		"widgets.example.test/Gadget/apps/hidden-gadget":      true,
		"desktop.kos.tsic.top/DesktopEntry/apps/hidden-entry": true,
	}}
	projection := ProjectUninstallBlockers(context.Background(), authorizer, blockers, nil)
	if len(projection.Visible) != 2 {
		t.Fatalf("visible blockers = %+v, want the readable extension and the kernel object", projection.Visible)
	}
	for _, name := range []string{"hidden-gadget", "hidden-entry"} {
		if strings.Contains(projection.Message, name) {
			t.Fatalf("message %q names the hidden blocker %q", projection.Message, name)
		}
	}
	if !strings.Contains(projection.Message, UninstallMergedExtensionReason) ||
		!strings.Contains(projection.Message, UninstallMergedDesktopReason) {
		t.Fatalf("message = %q, want both merged reasons", projection.Message)
	}
	if !strings.Contains(projection.Message, "visible-widget") || !strings.Contains(projection.Message, "downstream") {
		t.Fatalf("message = %q, want the readable details", projection.Message)
	}

	// An unreadable-only list still reports the merged reason; it never becomes
	// an empty reason or a completed state (KOSD-TC-189).
	onlyHidden := ProjectUninstallBlockers(context.Background(), authorizer, blockers[1:3], nil)
	if len(onlyHidden.Visible) != 0 || onlyHidden.Message == "" ||
		!strings.Contains(onlyHidden.Message, UninstallMergedExtensionReason) {
		t.Fatalf("hidden-only projection = %+v, want a merged reason and no details", onlyHidden)
	}
}

// TestProjectUninstallObject__filters_the_stored_projection_without_changing_the_gate
// pins the Application read path: the blocked list and UninstallBlocked
// conditions lose hidden identifiers, while phase, blocking time and stalled
// state stay exactly the authoritative values.
func TestProjectUninstallObject__filters_the_stored_projection_without_changing_the_gate(t *testing.T) {
	server := &Server{authorizer: blockerAuthorizer{hidden: map[string]bool{
		"widgets.example.test/Gadget/apps/hidden-gadget": true,
	}}}
	object := map[string]any{
		"apiVersion": "kos.tsic.top/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": "shop", "namespace": "apps"},
		"status": map[string]any{
			"phase": "Uninstalling",
			"uninstall": map[string]any{
				"blocked": []any{
					map[string]any{"group": "widgets.example.test", "kind": "Widget", "namespace": "apps", "name": "visible-widget"},
					map[string]any{"group": "widgets.example.test", "kind": "Gadget", "namespace": "apps", "name": "hidden-gadget"},
				},
				"blockedSince": "2026-12-18T10:00:00Z",
				"stalled":      true,
			},
			"conditions": []any{
				map[string]any{"type": "Reconciled", "status": "False", "reason": "UninstallBlocked",
					"message": "the uninstall is blocked by Gadget apps/hidden-gadget"},
				map[string]any{"type": "UninstallBlocked", "status": "True",
					"message": "the uninstall is blocked by Gadget apps/hidden-gadget"},
			},
		},
	}
	projected := server.ProjectUninstallObject(context.Background(), object)
	status := projected["status"].(map[string]any)
	uninstall := status["uninstall"].(map[string]any)
	blocked, _ := uninstall["blocked"].([]any)
	if len(blocked) != 1 {
		t.Fatalf("projected blocked = %v, want the one readable detail", blocked)
	}
	if _, hidden := blocked[0].(map[string]any)["name"]; !hidden || blocked[0].(map[string]any)["name"] != "visible-widget" {
		t.Fatalf("projected blocked = %v, want the visible widget only", blocked)
	}
	if uninstall["stalled"] != true || uninstall["blockedSince"] != "2026-12-18T10:00:00Z" || status["phase"] != "Uninstalling" {
		t.Fatalf("uninstall projection = %v, want the gate facts unchanged", uninstall)
	}
	conditions := status["conditions"].([]any)
	for _, raw := range conditions {
		condition := raw.(map[string]any)
		message, _ := condition["message"].(string)
		if strings.Contains(message, "hidden-gadget") {
			t.Fatalf("condition %v leaks the hidden blocker", condition)
		}
		if !strings.Contains(message, UninstallMergedExtensionReason) {
			t.Fatalf("condition message %q misses the merged reason", message)
		}
	}
	// The stored object is untouched: the authoritative gate keeps using the
	// complete list.
	original := object["status"].(map[string]any)["uninstall"].(map[string]any)["blocked"].([]any)
	if len(original) != 2 {
		t.Fatalf("the stored blocked list was mutated to %v", original)
	}
}
