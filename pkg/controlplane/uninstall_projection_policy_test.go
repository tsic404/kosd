package controlplane_test

import (
	"context"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/access"
	"github.com/tsic404/kosd/pkg/apptoken"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/write"
)

// uninstallSource serves the object bodies the blocker projection looks up.
type uninstallSource struct {
	objects map[string]controlplane.ObservedObject
}

func uninstallKey(objectType controlplane.ObjectType, namespace, name string) string {
	return objectType.Group + "|" + objectType.Kind + "|" + namespace + "|" + name
}

func (s uninstallSource) Get(_ context.Context, objectType controlplane.ObjectType, namespace, name string) (controlplane.ObservedObject, error) {
	observed, found := s.objects[uninstallKey(objectType, namespace, name)]
	if !found {
		return controlplane.ObservedObject{}, apierrors.NewNotFound(
			schema.GroupResource{Group: objectType.Group, Resource: objectType.Resource}, name)
	}
	return observed, nil
}

func (s uninstallSource) List(context.Context, controlplane.ObjectType, string) ([]controlplane.ObservedObject, error) {
	return nil, nil
}

// uninstallKinds reports the extension classes the control plane serves.
type uninstallKinds struct {
	classes map[string]controlplane.ExtensionObjectClass
}

func (k uninstallKinds) ObjectClass(group, kind string) (controlplane.ExtensionObjectClass, bool) {
	class, ok := k.classes[group+"/"+kind]
	return class, ok
}

// uninstallDeclarations is the access layer's snapshot of one declaration.
type uninstallDeclarations struct {
	declares map[string]string
	reads    map[string][]access.DeclaredRead
	writers  map[string][]write.Role
}

func (d uninstallDeclarations) DeclaredBy(group, kind string) (string, bool) {
	identifier, ok := d.declares[group+"/"+kind]
	return identifier, ok
}

func (d uninstallDeclarations) ReadScopes(identifier string) []access.DeclaredRead {
	return d.reads[identifier]
}

func (d uninstallDeclarations) ObjectWriters(group, kind string) ([]write.Role, bool) {
	writers, ok := d.writers[group+"/"+kind]
	if !ok {
		return nil, false
	}
	return writers, true
}

func (d uninstallDeclarations) AppInstall(string, string) (access.AppInstall, bool) {
	return access.AppInstall{}, false
}

func (d uninstallDeclarations) AppOrigin(string, string) (string, bool) {
	return "", false
}

// uninstallPolicyFixture is the TC-189 declaration: two non-desktop extension
// classes pointing at one application, the first readable by Member and the
// second only by Owner, plus a desktop class with the domain writer rule.
func uninstallPolicyFixture() (uninstallDeclarations, uninstallKinds) {
	const extension = "example.widgets"
	declarations := uninstallDeclarations{
		declares: map[string]string{
			"widgets.example.test/Widget":                                        extension,
			"widgets.example.test/Gadget":                                        extension,
			controlplane.DesktopEntryGroup + "/" + controlplane.DesktopEntryKind: extension,
		},
		reads: map[string][]access.DeclaredRead{extension: {
			{
				Grants:       []apptoken.Grant{{Group: "widgets.example.test", Kind: "Widget"}},
				RequiredRole: write.RoleMember,
				Namespaces:   []string{"apps"},
			},
			{
				Grants:       []apptoken.Grant{{Group: "widgets.example.test", Kind: "Gadget"}},
				RequiredRole: write.RoleOwner,
				Namespaces:   []string{"apps"},
			},
			{
				Grants:       []apptoken.Grant{{Group: controlplane.DesktopEntryGroup, Kind: controlplane.DesktopEntryKind}},
				RequiredRole: write.RoleOwner,
				Namespaces:   []string{"apps"},
			},
		}},
		writers: map[string][]write.Role{
			controlplane.DesktopEntryGroup + "/" + controlplane.DesktopEntryKind: {write.RoleOwner},
		},
	}
	kinds := uninstallKinds{classes: map[string]controlplane.ExtensionObjectClass{
		"widgets.example.test/Widget": {Versions: []string{"v1"}, Resource: "widgets", Namespaced: true},
		"widgets.example.test/Gadget": {Versions: []string{"v1"}, Resource: "gadgets", Namespaced: true},
		controlplane.DesktopEntryGroup + "/" + controlplane.DesktopEntryKind: {
			Versions: []string{"v1"}, Resource: "desktopentries", Namespaced: true,
		},
	}}
	return declarations, kinds
}

// uninstallingApplication builds one authoritative Application projection whose
// uninstall gate is held by refs.
func uninstallingApplication(refs ...controlplane.ObjectRef) map[string]any {
	blocked := make([]any, 0, len(refs))
	for _, ref := range refs {
		blocked = append(blocked, map[string]any{
			"group": ref.Group, "kind": ref.Kind, "namespace": ref.Namespace, "name": ref.Name,
		})
	}
	return map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": "shop", "namespace": "apps"},
		"status": map[string]any{
			"phase": "Uninstalling",
			"uninstall": map[string]any{
				"blocked":      blocked,
				"blockedSince": "2026-12-18T10:00:00Z",
				"stalled":      true,
			},
			"conditions": []any{
				map[string]any{"type": "UninstallBlocked", "status": "True",
					"message": "the uninstall is blocked by hidden detail"},
				map[string]any{"type": "Reconciled", "status": "False", "reason": "UninstallBlocked",
					"message": "the uninstall is blocked by hidden detail"},
			},
		},
	}
}

// uninstallProjectionServer builds the control-plane projection over the real
// access.Policy and the given declaration snapshot.
func uninstallProjectionServer(t *testing.T, roles access.ExtensionRoles, kinds uninstallKinds, session access.Session, objects map[string]controlplane.ObservedObject) *controlplane.Server {
	t.Helper()
	client := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	server, err := controlplane.New(controlplane.Config{
		Dynamic:    client,
		Source:     uninstallSource{objects: objects},
		Extensions: kinds,
		Authorizer: policyAuthorizer{
			policy:  &access.Policy{Extensions: roles},
			session: session,
		},
	})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	t.Cleanup(server.Close)
	return server
}

func projectedBlockerNames(t *testing.T, projected map[string]any) []string {
	t.Helper()
	status, ok := projected["status"].(map[string]any)
	if !ok {
		t.Fatalf("projected status = %v", projected["status"])
	}
	uninstall, _ := status["uninstall"].(map[string]any)
	raw, _ := uninstall["blocked"].([]any)
	names := make([]string, 0, len(raw))
	for _, item := range raw {
		entry, _ := item.(map[string]any)
		kind, _ := entry["kind"].(string)
		name, _ := entry["name"].(string)
		names = append(names, kind+"/"+name)
	}
	return names
}

func projectedConditionMessages(t *testing.T, projected map[string]any) []string {
	t.Helper()
	status := projected["status"].(map[string]any)
	conditions, _ := status["conditions"].([]any)
	messages := make([]string, 0, len(conditions))
	for _, raw := range conditions {
		condition, _ := raw.(map[string]any)
		message, _ := condition["message"].(string)
		messages = append(messages, message)
	}
	return messages
}

// TestUninstallProjection__hidesBlockedExtensionDetailsWithoutCurrentEvidence
// pins KOSD-C-18/33 through the real Policy: with the class declaration removed
// or the registry unreadable, Member and Owner both lose every restricted
// extension and desktop detail, keep the authoritative uninstall gate facts,
// and still see the merged reasons rather than an empty or completed state.
func TestUninstallProjection__hidesBlockedExtensionDetailsWithoutCurrentEvidence(t *testing.T) {
	_, kinds := uninstallPolicyFixture()
	blockers := []controlplane.ObjectRef{
		{Group: "widgets.example.test", Kind: "Widget", Namespace: "apps", Name: "widget-one"},
		{Group: "widgets.example.test", Kind: "Gadget", Namespace: "apps", Name: "gadget-one"},
		{Group: controlplane.DesktopEntryGroup, Kind: controlplane.DesktopEntryKind, Namespace: "apps", Name: "entry-one"},
	}
	objects := map[string]controlplane.ObservedObject{
		uninstallKey(controlplane.ObjectType{Group: controlplane.DesktopEntryGroup, Kind: controlplane.DesktopEntryKind}, "apps", "entry-one"): {
			Object: map[string]any{
				"metadata": map[string]any{"name": "entry-one", "namespace": "apps"},
				"spec":     map[string]any{"owner": "root"},
			},
		},
	}
	removedDeclaration := uninstallDeclarations{
		declares: map[string]string{},
		reads:    map[string][]access.DeclaredRead{},
		writers:  map[string][]write.Role{},
	}
	sessions := map[string]access.Session{
		"Member": {Username: "alice", Role: write.RoleMember},
		"Owner":  {Username: "root", Role: write.RoleOwner},
	}
	for name, session := range sessions {
		for _, fixture := range []struct {
			name  string
			roles access.ExtensionRoles
		}{
			{"declaration removed", removedDeclaration},
			{"registry unreadable", nil},
		} {
			t.Run(name+"/"+fixture.name, func(t *testing.T) {
				server := uninstallProjectionServer(t, fixture.roles, kinds, session, objects)
				object := uninstallingApplication(blockers...)
				projected := server.ProjectUninstallObject(context.Background(), object)
				if names := projectedBlockerNames(t, projected); len(names) != 0 {
					t.Fatalf("projected blockers = %v, want every restricted detail hidden", names)
				}
				status := projected["status"].(map[string]any)
				uninstall := status["uninstall"].(map[string]any)
				if status["phase"] != "Uninstalling" || uninstall["stalled"] != true || uninstall["blockedSince"] != "2026-12-18T10:00:00Z" {
					t.Fatalf("gate facts = phase %v uninstall %v, want the authoritative blocked state", status["phase"], uninstall)
				}
				for _, message := range projectedConditionMessages(t, projected) {
					if strings.Contains(message, "widget-one") || strings.Contains(message, "gadget-one") || strings.Contains(message, "entry-one") {
						t.Fatalf("condition message %q leaks a hidden identity", message)
					}
					if !strings.Contains(message, controlplane.UninstallMergedExtensionReason) ||
						!strings.Contains(message, controlplane.UninstallMergedDesktopReason) {
						t.Fatalf("condition message %q misses the merged reasons", message)
					}
				}
				original := object["status"].(map[string]any)["uninstall"].(map[string]any)["blocked"].([]any)
				if len(original) != len(blockers) {
					t.Fatalf("authoritative blocked list = %v, want the gate unchanged", original)
				}
			})
		}
	}
}

// TestUninstallProjection__appliesTheCurrentClassReadRulePerSession pins
// KOSD-TC-189's non-desktop Member/Owner contrast through the real Policy: the
// Member sees the class whose namespace and role it holds, the Owner sees both
// declared classes, and the hidden class leaves only the merged extension
// reason while the kernel blocker stays visible.
func TestUninstallProjection__appliesTheCurrentClassReadRulePerSession(t *testing.T) {
	declarations, kinds := uninstallPolicyFixture()
	blockers := []controlplane.ObjectRef{
		{Group: "widgets.example.test", Kind: "Widget", Namespace: "apps", Name: "widget-one"},
		{Group: "widgets.example.test", Kind: "Gadget", Namespace: "apps", Name: "gadget-one"},
		{Group: api.Group, Kind: "Deployment", Namespace: "apps", Name: "downstream"},
	}
	serverFor := func(session access.Session) *controlplane.Server {
		return uninstallProjectionServer(t, declarations, kinds, session, nil)
	}

	member := serverFor(access.Session{Username: "alice", Role: write.RoleMember}).ProjectUninstallObject(
		context.Background(), uninstallingApplication(blockers...))
	memberNames := projectedBlockerNames(t, member)
	if strings.Join(memberNames, ",") != "Widget/widget-one,Deployment/downstream" {
		t.Fatalf("Member blockers = %v, want the readable class and the kernel blocker", memberNames)
	}
	for _, message := range projectedConditionMessages(t, member) {
		if strings.Contains(message, "gadget-one") {
			t.Fatalf("Member condition %q leaks the Owner-only class", message)
		}
		if !strings.Contains(message, controlplane.UninstallMergedExtensionReason) {
			t.Fatalf("Member condition %q misses the merged extension reason", message)
		}
	}

	owner := serverFor(access.Session{Username: "root", Role: write.RoleOwner}).ProjectUninstallObject(
		context.Background(), uninstallingApplication(blockers...))
	ownerNames := projectedBlockerNames(t, owner)
	if strings.Join(ownerNames, ",") != "Widget/widget-one,Gadget/gadget-one,Deployment/downstream" {
		t.Fatalf("Owner blockers = %v, want both readable classes and the kernel blocker", ownerNames)
	}
	for _, message := range projectedConditionMessages(t, owner) {
		if strings.Contains(message, controlplane.UninstallMergedExtensionReason) {
			t.Fatalf("Owner condition %q carries a hidden reason with every class readable", message)
		}
		if !strings.Contains(message, "widget-one") || !strings.Contains(message, "gadget-one") {
			t.Fatalf("Owner condition %q misses the readable details", message)
		}
	}

	// TC-189: once the Member-readable class object is deleted, the Member
	// loses every blocker detail but still sees the stalled uninstall through
	// the merged extension reason; the Owner keeps the remaining class detail.
	memberAfterReadableGone := serverFor(access.Session{Username: "alice", Role: write.RoleMember}).ProjectUninstallObject(
		context.Background(), uninstallingApplication(blockers[1:2]...))
	if names := projectedBlockerNames(t, memberAfterReadableGone); len(names) != 0 {
		t.Fatalf("Member blockers after the readable object is gone = %v, want every detail hidden", names)
	}
	memberAfterReadableGoneStatus := memberAfterReadableGone["status"].(map[string]any)
	memberAfterReadableGoneUninstall := memberAfterReadableGoneStatus["uninstall"].(map[string]any)
	if memberAfterReadableGoneStatus["phase"] != "Uninstalling" || memberAfterReadableGoneUninstall["stalled"] != true {
		t.Fatalf("Member uninstall after the readable object is gone = phase %v uninstall %v, want the stall kept",
			memberAfterReadableGoneStatus["phase"], memberAfterReadableGoneUninstall)
	}
	for _, message := range projectedConditionMessages(t, memberAfterReadableGone) {
		if strings.Contains(message, "gadget-one") {
			t.Fatalf("Member condition %q leaks the Owner-only class", message)
		}
		if !strings.Contains(message, controlplane.UninstallMergedExtensionReason) {
			t.Fatalf("Member condition %q misses the merged extension reason", message)
		}
	}

	ownerAfterReadableGone := serverFor(access.Session{Username: "root", Role: write.RoleOwner}).ProjectUninstallObject(
		context.Background(), uninstallingApplication(blockers[1:2]...))
	if names := projectedBlockerNames(t, ownerAfterReadableGone); strings.Join(names, ",") != "Gadget/gadget-one" {
		t.Fatalf("Owner blockers after the readable object is gone = %v, want the remaining classes readable", names)
	}
}
