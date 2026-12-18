package instance

import (
	"context"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/access"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/apptoken"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/write"
)

// previewDeclarations is the access layer's view of one extension declaration:
// Widget is readable by Member, Gadget only by Owner, and DesktopEntry only by
// its per-object Owner rule.
type previewDeclarations struct {
	declares map[string]string
	reads    map[string][]access.DeclaredRead
	writers  map[string][]write.Role
}

func (d previewDeclarations) DeclaredBy(group, kind string) (string, bool) {
	identifier, ok := d.declares[group+"/"+kind]
	return identifier, ok
}

func (d previewDeclarations) ReadScopes(identifier string) []access.DeclaredRead {
	return d.reads[identifier]
}

func (d previewDeclarations) ObjectWriters(group, kind string) ([]write.Role, bool) {
	writers, ok := d.writers[group+"/"+kind]
	if !ok {
		return nil, false
	}
	return writers, true
}

func (d previewDeclarations) AppInstall(string, string) (access.AppInstall, bool) {
	return access.AppInstall{}, false
}

func (d previewDeclarations) AppOrigin(string, string) (string, bool) {
	return "", false
}

func previewPolicyFixture() previewDeclarations {
	const extension = "example.widgets"
	return previewDeclarations{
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
}

// blockingApplication stores one Uninstalling application held by refs.
func blockingApplication(t *testing.T, refs ...v1beta1.ObjectRef) map[string]any {
	t.Helper()
	blockedSince := metav1.NewTime(time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC))
	application := &v1beta1.Application{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "Application"},
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default", UID: types.UID("uid-1"), ResourceVersion: "42"},
		Spec:       v1beta1.ApplicationSpec{Owner: "alice", DefinitionRef: "web", Namespace: "apps"},
		Status: v1beta1.ApplicationStatus{
			ObjectStatus: v1beta1.ObjectStatus{Phase: "Uninstalling"},
			Uninstall: &v1beta1.UninstallStatus{
				Blocked:      refs,
				BlockedSince: &blockedSince,
				Stalled:      true,
			},
		},
	}
	object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(application)
	if err != nil {
		t.Fatalf("encode the stored instance: %v", err)
	}
	return object
}

func blockedWarningMessage(plan app.UninstallPlan) string {
	for _, warning := range plan.Warnings {
		if warning.Code == app.UninstallWarningBlocked {
			return warning.Message
		}
	}
	return ""
}

func previewWithPolicy(t *testing.T, ctx context.Context, roles access.ExtensionRoles, blocked []v1beta1.ObjectRef) (UninstallPreview, map[string]any) {
	t.Helper()
	object := blockingApplication(t, blocked...)
	source := &instanceSource{
		objects: map[string]controlplane.ObservedObject{
			"Application/default/web": {Object: object, ObservedAt: observedNow},
		},
	}
	service := New(Config{
		Source:     source,
		Authorizer: identity.Authorizer{Policy: &access.Policy{Extensions: roles}},
		Changes:    &instanceChanges{},
		Now:        func() time.Time { return observedNow },
	})
	preview, failure := service.UninstallPreview(ctx, "default", "web")
	if failure != nil {
		t.Fatalf("uninstall preview failed: %+v", failure)
	}
	return preview, object
}

func previewSession(role write.Role) context.Context {
	return identity.WithSession(context.Background(), identity.Session{Username: "alice", Role: role})
}

// TestUninstallPreview__scopesBlockedDetailsToTheSessionReadRule pins
// KOSD-TC-189's non-desktop Member/Owner contrast through the real Policy: the
// Member sees only the class its role and namespace admit, while the Owner
// sees both, and the hidden class contributes one merged reason.
func TestUninstallPreview__scopesBlockedDetailsToTheSessionReadRule(t *testing.T) {
	blocked := []v1beta1.ObjectRef{
		{Group: "widgets.example.test", Version: "v1", Kind: "Widget", Namespace: "apps", Name: "widget-one"},
		{Group: "widgets.example.test", Version: "v1", Kind: "Gadget", Namespace: "apps", Name: "gadget-one"},
	}
	declarations := previewPolicyFixture()

	member, _ := previewWithPolicy(t, previewSession(write.RoleMember), declarations, blocked)
	if len(member.Plan.Blocked) != 1 || member.Plan.Blocked[0].Kind != "Widget" || member.Plan.Blocked[0].Name != "widget-one" {
		t.Fatalf("Member blocked = %+v, want only the readable Widget", member.Plan.Blocked)
	}
	memberMessage := blockedWarningMessage(member.Plan)
	if !strings.Contains(memberMessage, "widget-one") ||
		!strings.Contains(memberMessage, controlplane.UninstallMergedExtensionReason) ||
		strings.Contains(memberMessage, "gadget-one") {
		t.Fatalf("Member warning = %q, want the readable detail and the merged reason without the hidden one", memberMessage)
	}

	ownerSession := identity.WithSession(context.Background(), identity.Session{Username: "root", Role: write.RoleOwner})
	owner, _ := previewWithPolicy(t, ownerSession, declarations, blocked)
	if len(owner.Plan.Blocked) != 2 {
		t.Fatalf("Owner blocked = %+v, want both classes", owner.Plan.Blocked)
	}
	ownerMessage := blockedWarningMessage(owner.Plan)
	if !strings.Contains(ownerMessage, "widget-one") || !strings.Contains(ownerMessage, "gadget-one") ||
		strings.Contains(ownerMessage, controlplane.UninstallMergedExtensionReason) {
		t.Fatalf("Owner warning = %q, want both details and no hidden reason", ownerMessage)
	}

	// TC-189: after the Member-readable object is deleted, the Member still
	// sees the stalled uninstall through the merged extension reason; deleting
	// the Owner-only object releases the preview's block.
	memberAfterFirst, _ := previewWithPolicy(t, previewSession(write.RoleMember), declarations, blocked[1:])
	if len(memberAfterFirst.Plan.Blocked) != 0 {
		t.Fatalf("Member blocked after the readable object is gone = %+v, want no detail", memberAfterFirst.Plan.Blocked)
	}
	memberRemaining := blockedWarningMessage(memberAfterFirst.Plan)
	if !strings.Contains(memberRemaining, controlplane.UninstallMergedExtensionReason) ||
		strings.Contains(memberRemaining, "gadget-one") ||
		strings.Contains(memberRemaining, controlplane.UninstallMergedDesktopReason) {
		t.Fatalf("Member warning after the readable object is gone = %q, want only the merged extension reason", memberRemaining)
	}
	ownerAfterFirst, _ := previewWithPolicy(t, ownerSession, declarations, blocked[1:])
	if len(ownerAfterFirst.Plan.Blocked) != 1 || ownerAfterFirst.Plan.Blocked[0].Name != "gadget-one" {
		t.Fatalf("Owner blocked after the readable object is gone = %+v, want the Owner-only Gadget", ownerAfterFirst.Plan.Blocked)
	}
	released, _ := previewWithPolicy(t, ownerSession, declarations, nil)
	if len(released.Plan.Blocked) != 0 || blockedWarningMessage(released.Plan) != "" {
		t.Fatalf("Owner preview after both blockers are gone = blocked %+v warning %q, want the block released",
			released.Plan.Blocked, blockedWarningMessage(released.Plan))
	}
}

// TestUninstallPreview__hidesBlockedDetailsWithoutACurrentDeclaration pins
// KOSD-C-18/33 in the preview path: when the class declarations are gone or the
// registry is unreadable, Member and Owner both receive the merged reasons with
// no object identity, while the preview still reports the uninstall as blocked
// and leaves the stored authoritative list untouched.
func TestUninstallPreview__hidesBlockedDetailsWithoutACurrentDeclaration(t *testing.T) {
	blocked := []v1beta1.ObjectRef{
		{Group: "widgets.example.test", Version: "v1", Kind: "Gadget", Namespace: "apps", Name: "gadget-one"},
		{Group: controlplane.DesktopEntryGroup, Version: "v1", Kind: controlplane.DesktopEntryKind, Namespace: "apps", Name: "entry-one"},
	}
	removed := previewDeclarations{
		declares: map[string]string{},
		reads:    map[string][]access.DeclaredRead{},
		writers:  map[string][]write.Role{},
	}
	sessions := map[string]context.Context{
		"Member": previewSession(write.RoleMember),
		"Owner":  identity.WithSession(context.Background(), identity.Session{Username: "root", Role: write.RoleOwner}),
	}
	for name, ctx := range sessions {
		for _, fixture := range []struct {
			name  string
			roles access.ExtensionRoles
		}{
			{"declaration removed", removed},
			{"registry unreadable", nil},
		} {
			t.Run(name+"/"+fixture.name, func(t *testing.T) {
				preview, stored := previewWithPolicy(t, ctx, fixture.roles, blocked)
				if len(preview.Plan.Blocked) != 0 {
					t.Fatalf("preview blocked = %+v, want every restricted detail hidden", preview.Plan.Blocked)
				}
				message := blockedWarningMessage(preview.Plan)
				if message == "" {
					t.Fatal("the preview stopped reporting the authoritative uninstall block")
				}
				if strings.Contains(message, "gadget-one") || strings.Contains(message, "entry-one") {
					t.Fatalf("preview warning %q leaks a hidden identity", message)
				}
				if !strings.Contains(message, controlplane.UninstallMergedExtensionReason) ||
					!strings.Contains(message, controlplane.UninstallMergedDesktopReason) {
					t.Fatalf("preview warning %q misses the merged reasons", message)
				}
				status := stored["status"].(map[string]any)
				uninstall := status["uninstall"].(map[string]any)
				authoritative, _ := uninstall["blocked"].([]any)
				if len(authoritative) != len(blocked) {
					t.Fatalf("stored authoritative blocked list = %v, want it unchanged", authoritative)
				}
			})
		}
	}
}
