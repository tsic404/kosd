package kernel

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/approval"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/legacyremoval"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/pages"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/pkg/write"
)

func desktopProjectionForTest(t *testing.T) (*Projection, string) {
	t.Helper()
	classResource := schema.GroupVersionResource{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "systemcomponents"}
	providerResource := schema.GroupVersionResource{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "providers"}
	resources := map[schema.GroupKind]string{
		{Group: api.Group, Kind: "SystemComponent"}: "systemcomponents",
		{Group: api.Group, Kind: "Endpoint"}:        "endpoints",
		{Group: api.Group, Kind: "Provider"}:        "providers",
	}
	declaration := extension.Declaration{
		Identifier: "kos-dashboard", Version: "1.0.0", APIGroup: legacyremoval.DesktopEntryGroup,
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: legacyremoval.DesktopEntryGroup, Kind: legacyremoval.DesktopEntryKind,
				Resource: legacyremoval.DesktopEntryResource, Versions: []string{"v1"}, Namespaced: true,
			}},
			Controllers: []extension.Controller{{
				ID: "desktop-entry",
				Manages: []extension.GroupKind{{
					Group: legacyremoval.DesktopEntryGroup, Kind: legacyremoval.DesktopEntryKind,
				}},
			}},
		},
		Permissions: []extension.Permission{
			{
				Contribution: legacyremoval.DesktopEntryKind,
				ReadScope: extension.ReadScope{
					Kinds: []extension.GroupKind{{
						Group: legacyremoval.DesktopEntryGroup, Kind: legacyremoval.DesktopEntryKind,
					}},
					Namespaces: []string{"apps-a", "apps-b"},
				},
			},
			{
				Contribution:  legacyremoval.DesktopEntryKind,
				ObjectWriters: extension.RoleSet{write.RoleOwner},
			},
		},
	}
	content, digest, err := extension.Pack(declaration, nil)
	if err != nil {
		t.Fatalf("pack declaration: %v", err)
	}
	component := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "SystemComponent",
		"metadata": map[string]any{
			"name":   "kos-dashboard",
			"uid":    "install-uid-1",
			"labels": map[string]any{markers.ManagedBy: write.ManagedByValue},
		},
		"spec": map[string]any{"package": map[string]any{"reference": "test://dashboard", "digest": digest}},
	}}
	cluster := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			classResource:    "SystemComponentList",
			providerResource: "ProviderList",
			{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "endpoints"}: "EndpointList",
			{Group: "", Version: "v1", Resource: "configmaps"}:                               "ConfigMapList",
		}, component)
	installApplyReactor(cluster, classResource)
	installApplyReactor(cluster, providerResource)
	installApplyReactor(cluster, schema.GroupVersionResource{Version: "v1", Resource: "configmaps"})
	kubeClient := kubefake.NewSimpleClientset()
	writer := &write.Writer{Dynamic: cluster, Resources: resources}
	projection := NewProjection()
	loops := &kernelLoops{config: loopConfig{
		Dynamic:    cluster,
		Resources:  resources,
		Writer:     writer,
		Projection: projection,
		Kube:       kubeClient,
		Logger:     slog.New(slog.DiscardHandler),
	}}
	installer := &extension.Installer{
		Dynamic:   cluster,
		Resources: resources,
		Artifacts: extension.MemoryArtifacts{"test://dashboard": content},
		Status:    writer,
		Admission: kubeClient,
		Webhook:   &reference.WebhookEndpoint{URL: "https://kos-control-plane.kos.svc:8443", CABundle: []byte("test-ca")},
		Log:       loops.config.Logger,
	}
	loops.installPass(context.Background(), installer)
	return projection, digest
}

type staticAuthorizer struct {
	allow map[string]bool
}

func (a staticAuthorizer) Decide(_ context.Context, request controlplane.Request) (controlplane.Grant, error) {
	if a.allow[request.Ref.Namespace+"/"+request.Ref.Name] {
		return controlplane.Grant{Actor: "owner"}, nil
	}
	return controlplane.Grant{}, controlplane.ErrUnadmitted
}

// TestLegacyCatalog__ResolvesInstallationApprovedNamespacesEntriesAndEvidence
// covers KOSD-C-128 and KOSD-C-139 wiring in pkg/kernel: the catalog derives
// active approved delete namespaces and declared readable namespaces, lists all
// accounts' DesktopEntries, resolves visible Applications by UID, checks
// declared EntryWrite roles, and reads immutable account identity and ownership
// audit evidence from the control-plane store.
func TestLegacyCatalog__ResolvesInstallationApprovedNamespacesEntriesAndEvidence(t *testing.T) {
	ctx := context.Background()
	projection, digest := desktopProjectionForTest(t)

	store, err := identity.Open(ctx, identity.OpenOptions{Path: filepath.Join(t.TempDir(), "controlplane.db")})
	if err != nil {
		t.Fatalf("open identity store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	if err := store.CreateUser(ctx, identity.User{
		ID: "user-1", Username: "owner", Role: write.RoleOwner,
		CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("create owner: %v", err)
	}
	ownerUser, err := store.UserByName(ctx, "owner")
	if err != nil {
		t.Fatalf("read owner: %v", err)
	}
	if ownerUser.AccountID == "" {
		t.Fatal("owner has no immutable accountId")
	}

	trail := identity.AuditTrail{Store: store}
	if err := trail.RecordOwnership(ctx, controlplane.AuditRecord{
		Actor:           "owner",
		ActorAccountID:  ownerUser.AccountID,
		Object:          controlplane.ObjectRef{Group: legacyremoval.DesktopEntryGroup, Kind: legacyremoval.DesktopEntryKind, Namespace: "apps-a", Name: "entry-1"},
		ObjectUID:       "entry-uid-1",
		ObjectGroup:     legacyremoval.DesktopEntryGroup,
		ObjectResource:  legacyremoval.DesktopEntryResource,
		ObjectNamespace: "apps-a",
		ObjectName:      "entry-1",
		Executor:        controlplane.ExtensionExecutorIdentity,
	}); err != nil {
		t.Fatalf("record ownership: %v", err)
	}

	entryA := approval.Entry{
		Component: "kos-dashboard", PackageDigest: digest, Controller: "desktop-entry",
		Group: legacyremoval.DesktopEntryGroup, Resource: legacyremoval.DesktopEntryResource, Namespace: "apps-a",
	}
	entryRetired := approval.Entry{
		Component: "kos-dashboard", PackageDigest: digest, Controller: "desktop-entry",
		Group: legacyremoval.DesktopEntryGroup, Resource: legacyremoval.DesktopEntryResource, Namespace: "apps-b",
	}
	runtimeMgr := &RuntimeManager{
		namespace: api.SystemNamespace,
		registrations: []ControllerRegistration{{
			Component: "kos-dashboard", ComponentUID: "install-uid-1", Identifier: "kos-dashboard",
			Controller: "desktop-entry", Install: api.SystemNamespace, PackageDigest: digest,
			ServiceAccount: "kos-dashboard-desktop-entry", PermissionsVerified: true,
		}},
		ledger: &approval.Ledger{
			Entries: []approval.Entry{entryA, entryRetired},
			States: map[string]string{
				entryA.CanonicalKey():       approval.StateActive,
				entryRetired.CanonicalKey(): approval.StateRetired,
			},
			Bindings: []approval.Binding{{
				Entry: entryA, ComponentUID: "install-uid-1", PackageDigest: digest,
				Controller: "desktop-entry", ServiceAccount: "kos-dashboard-desktop-entry",
				Namespace: "apps-a", Enabled: true,
			}},
		},
	}

	cluster := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			desktopEntryResource: "DesktopEntryList",
			applicationResource:  "ApplicationList",
		},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": legacyremoval.DesktopEntryGroup + "/v1", "kind": legacyremoval.DesktopEntryKind,
			"metadata": map[string]any{"name": "entry-1", "namespace": "apps-a", "uid": "entry-uid-1", "resourceVersion": "5"},
			"spec":     map[string]any{"owner": "owner", "applicationRef": map[string]any{"group": api.Group, "kind": "Application", "namespace": "apps-a", "name": "shop"}},
			"status":   map[string]any{"cleanupState": legacyremoval.CleanupStateLegacyUnverifiable},
		}},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": legacyremoval.DesktopEntryGroup + "/v1", "kind": legacyremoval.DesktopEntryKind,
			"metadata": map[string]any{"name": "entry-other", "namespace": "apps-a", "uid": "entry-uid-2", "resourceVersion": "6"},
			"spec":     map[string]any{"owner": "other"},
		}},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version, "kind": "Application",
			"metadata": map[string]any{"name": "shop", "namespace": "apps-a", "uid": "app-uid-1", "resourceVersion": "9"},
		}},
	)
	authorizer := staticAuthorizer{allow: map[string]bool{"apps-a/shop": true}}
	catalog := newLegacyCatalog(store, projection, cluster, authorizer, runtimeMgr)

	install, err := catalog.Installation(ctx)
	if err != nil {
		t.Fatalf("Installation: %v", err)
	}
	if install.UID != "install-uid-1" || install.Declaration != digest || install.Extension != "kos-dashboard" {
		t.Fatalf("install = %+v", install)
	}
	if len(install.ApprovedDeleteNamespaces) != 1 || install.ApprovedDeleteNamespaces[0] != "apps-a" {
		t.Fatalf("approved = %v, want [apps-a]", install.ApprovedDeleteNamespaces)
	}
	if len(install.ReadableNamespaces) != 2 || install.ReadableNamespaces[0] != "apps-a" || install.ReadableNamespaces[1] != "apps-b" {
		t.Fatalf("readable = %v, want [apps-a apps-b]", install.ReadableNamespaces)
	}

	entries, err := catalog.ListDesktopEntries(ctx, []string{"apps-a"})
	if err != nil || len(entries) != 2 {
		t.Fatalf("ListDesktopEntries = %+v, %v; want both accounts' entries", entries, err)
	}
	if entries[0].UID != "entry-uid-1" || entries[0].CleanupState != legacyremoval.CleanupStateLegacyUnverifiable ||
		entries[0].ApplicationRef == nil || entries[0].ApplicationRef.UID != nil {
		t.Fatalf("entries[0] = %+v, want entry-1 with nil missing UID", entries[0])
	}

	ownerSession := legacyremoval.SessionIdentity{Username: "owner", AccountID: ownerUser.AccountID, Role: string(write.RoleOwner)}
	app, found, err := catalog.FindApplication(ctx, ownerSession, "app-uid-1")
	if err != nil || !found || !app.Visible || app.Namespace != "apps-a" || app.ResourceVersion != "9" {
		t.Fatalf("FindApplication = %+v, found=%v, err=%v", app, found, err)
	}

	evidence, err := catalog.OwnershipEvidence(ctx, "entry-uid-1")
	if err != nil || len(evidence) != 1 || evidence[0].ActorAccountID != ownerUser.AccountID {
		t.Fatalf("OwnershipEvidence = %+v, %v", evidence, err)
	}
	if ok, err := catalog.EntryWrite(ctx, ownerSession); err != nil || !ok {
		t.Fatalf("EntryWrite(owner) = %v, %v; want true", ok, err)
	}
	if ok, err := catalog.EntryWrite(ctx, legacyremoval.SessionIdentity{Role: string(write.RoleMember)}); err != nil || ok {
		t.Fatalf("EntryWrite(member) = %v, %v; want false", ok, err)
	}
	if role, err := catalog.Role(ctx, ownerSession); err != nil || role != write.RoleOwner {
		t.Fatalf("Role(owner) = %q, %v; want owner", role, err)
	}
	if _, err := catalog.Role(ctx, legacyremoval.SessionIdentity{Username: "owner", AccountID: "wrong-account-id"}); !errors.Is(err, legacyremoval.ErrAuthorityDenied) {
		t.Fatalf("Role(wrong accountId) = %v, want ErrAuthorityDenied", err)
	}
}

// TestLegacyCatalog__AdmitsTheRegistrationOfTheInstallationNamespace covers
// KOSD-C-128 / KOSD-TC-209: the install command and the resident loop register
// the desktop controller with the installation namespace as the install
// instance. Only that registration drives the approved delete namespaces and
// opens the cutover gate; a registration naming another install instance or
// the extension identifier must not.
func TestLegacyCatalog__AdmitsTheRegistrationOfTheInstallationNamespace(t *testing.T) {
	projection, digest := desktopProjectionForTest(t)
	entry := approval.Entry{
		Component: "kos-dashboard", PackageDigest: digest, Controller: "desktop-entry",
		Group: legacyremoval.DesktopEntryGroup, Resource: legacyremoval.DesktopEntryResource, Namespace: "apps-a",
	}
	tests := []struct {
		name                  string
		installationNamespace string
		registrationInstall   string
		wantApproved          string
	}{
		{
			name:                  "installation namespace",
			installationNamespace: api.SystemNamespace,
			registrationInstall:   api.SystemNamespace,
			wantApproved:          "apps-a",
		},
		{
			name:                  "non-default installation namespace",
			installationNamespace: "ops-system",
			registrationInstall:   "ops-system",
			wantApproved:          "apps-a",
		},
		{
			name:                  "legacy registration without install instance",
			installationNamespace: api.SystemNamespace,
			registrationInstall:   "",
			wantApproved:          "apps-a",
		},
		{
			name:                  "extension identifier as install instance",
			installationNamespace: api.SystemNamespace,
			registrationInstall:   "kos-dashboard",
		},
		{
			name:                  "another installation instance",
			installationNamespace: api.SystemNamespace,
			registrationInstall:   "ops-system",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cluster := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
				map[schema.GroupVersionResource]string{
					desktopEntryResource: "DesktopEntryList",
					applicationResource:  "ApplicationList",
				})
			runtimeMgr := &RuntimeManager{
				namespace: test.installationNamespace,
				registrations: []ControllerRegistration{{
					Component: "kos-dashboard", ComponentUID: "install-uid-1", Identifier: "kos-dashboard",
					Controller: "desktop-entry", Install: test.registrationInstall, PackageDigest: digest,
					ServiceAccount: "kos-dashboard-desktop-entry", PermissionsVerified: true,
				}},
				ledger: &approval.Ledger{
					Entries: []approval.Entry{entry},
					States:  map[string]string{entry.CanonicalKey(): approval.StateActive},
					Bindings: []approval.Binding{{
						Entry: entry, ComponentUID: "install-uid-1", PackageDigest: digest,
						Controller: "desktop-entry", ServiceAccount: "kos-dashboard-desktop-entry",
						Namespace: "apps-a", Enabled: true,
					}},
				},
			}
			catalog := newLegacyCatalog(nil, projection, cluster, nil, runtimeMgr)
			install, err := catalog.Installation(context.Background())
			if err != nil {
				t.Fatalf("Installation: %v", err)
			}
			if got := strings.Join(install.ApprovedDeleteNamespaces, ","); got != test.wantApproved {
				t.Fatalf("approved delete namespaces = %q, want %q", got, test.wantApproved)
			}
		})
	}
}

// TestGate__MountsLegacyRemovalAheadOfBearerAuth covers KOSD-C-132 / KOSD-C-136:
// the four public legacy-removal routes bypass the bearer account gate and are
// authenticated directly by the trusted entry handler.
func TestGate__MountsLegacyRemovalAheadOfBearerAuth(t *testing.T) {
	domain, err := controlplane.New(controlplane.Config{
		Dynamic: dynamicfake.NewSimpleDynamicClient(runtime.NewScheme()),
	})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	t.Cleanup(domain.Close)
	hit := ""
	gate := Gate{
		Accounts: identity.New(nil, identity.Config{}),
		Domain:   domain,
		Pages:    pages.NewAPI(nil, nil),
		LegacyRemoval: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hit = r.Method + " " + r.URL.Path
			w.WriteHeader(http.StatusTeapot)
		}),
		Next: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	}
	handler := gate.Handler()
	for _, tc := range [][2]string{
		{http.MethodPost, legacyremoval.SelectionsPath},
		{http.MethodPost, legacyremoval.ExchangePath},
		{http.MethodPost, legacyremoval.RequestsPath},
		{http.MethodGet, legacyremoval.RequestPrefix + "R1"},
	} {
		hit = ""
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(tc[0], tc[1], strings.NewReader("{}")))
		if rec.Code != http.StatusTeapot || hit != tc[0]+" "+tc[1] {
			t.Fatalf("%s %s -> code=%d hit=%q, want trusted entry", tc[0], tc[1], rec.Code, hit)
		}
	}
}
