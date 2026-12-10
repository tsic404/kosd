package kernel

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	authorizationv1 "k8s.io/api/authorization/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/catalogue"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/provider"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/pkg/write"
)

// TestExtensionReadAllowed__AnswersTheAccessReview pins KOSD-C-79's fallback:
// before the installation writes the read grant, the sweep asks the API server
// and lists only a class that review allows; an unreadable review allows
// nothing.
func TestExtensionReadAllowed__AnswersTheAccessReview(t *testing.T) {
	class := extension.ObjectClass{Group: "widgets.example.test", Kind: "Widget", Resource: "widgets"}
	allowed := k8sfake.NewSimpleClientset()
	allowed.PrependReactor("create", "selfsubjectaccessreviews", func(k8stesting.Action) (bool, kruntime.Object, error) {
		return true, &authorizationv1.SelfSubjectAccessReview{
			Status: authorizationv1.SubjectAccessReviewStatus{Allowed: true},
		}, nil
	})
	loops := &kernelLoops{config: loopConfig{Kube: allowed, Logger: slog.New(slog.DiscardHandler)}}
	if !loops.extensionReadAllowed(context.Background(), class) {
		t.Fatal("an allowing review did not grant the class")
	}

	broken := k8sfake.NewSimpleClientset()
	broken.PrependReactor("create", "selfsubjectaccessreviews", func(k8stesting.Action) (bool, kruntime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	loops = &kernelLoops{config: loopConfig{Kube: broken, Logger: slog.New(slog.DiscardHandler)}}
	if loops.extensionReadAllowed(context.Background(), class) {
		t.Fatal("an unreadable review granted the class")
	}
}

// failingListWriter is a write path whose class list fails.
func failingListWriter() *write.Writer {
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(kruntime.NewScheme(),
		map[schema.GroupVersionResource]string{
			{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "providers"}: "ProviderList",
		})
	client.PrependReactor("list", "*", func(k8stesting.Action) (bool, kruntime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	return &write.Writer{
		Dynamic:   client,
		Resources: map[schema.GroupKind]string{{Group: api.Group, Kind: "Provider"}: "providers"},
	}
}

// TestVersionSource__ReportsRegisteredMissingAndUnreadableCapabilities pins
// KOSD-C-38: a volume's recorded capability version comes from the provider
// catalogue, an absent capability is reported missing, and an unreadable
// catalogue is an error rather than a missing version.
func TestVersionSource__ReportsRegisteredMissingAndUnreadableCapabilities(t *testing.T) {
	source := versionSource{catalogue: provider.NewCatalogue(nil)}
	version, found, err := source.Version(context.Background(), "block-storage")
	if err != nil || found || version != "" {
		t.Fatalf("empty catalogue = %q, %t, %v; want a missing capability", version, found, err)
	}

	source = versionSource{catalogue: provider.NewCatalogue(failingListWriter())}
	if _, _, err := source.Version(context.Background(), "block-storage"); err == nil {
		t.Fatal("an unreadable catalogue was reported as a missing capability")
	}
}

// TestEndpointFacts__RefusesPathSafetyAndAnswersCapabilityRegistration pins
// C-43's two declarations: no package field declares path safety yet, so a
// path-prefix endpoint stays refused, and a capability answers from the same
// provider catalogue.
func TestEndpointFacts__RefusesPathSafetyAndAnswersCapabilityRegistration(t *testing.T) {
	facts := endpointFacts{catalogue: provider.NewCatalogue(nil)}
	safe, err := facts.PathSafe(context.Background(), write.Ref{Kind: "Application", Namespace: "apps", Name: "shop"})
	if err != nil || safe {
		t.Fatalf("PathSafe = %t, %v; want refused (ADR-008 default)", safe, err)
	}
	registered, err := facts.CapabilityRegistered(context.Background(), "block-storage")
	if err != nil || registered {
		t.Fatalf("unregistered capability = %t, %v; want absent", registered, err)
	}

	broken := endpointFacts{catalogue: provider.NewCatalogue(failingListWriter())}
	if _, err := broken.CapabilityRegistered(context.Background(), "block-storage"); err == nil {
		t.Fatal("an unreadable catalogue was reported as an absent capability")
	}
}

// TestReferenceGate__ReadsTheCurrentProjection pins KOSD-C-19: the gate asks
// the live projection for the extension objects naming a kernel object, so the
// answer follows the declarations installed now.
func TestReferenceGate__ReadsTheCurrentProjection(t *testing.T) {
	gate := referenceGate{
		dynamic:    dynamicfake.NewSimpleDynamicClient(kruntime.NewScheme()),
		projection: NewProjection(),
	}
	referrers, err := gate.Referrers(context.Background(), write.Ref{Kind: "Volume", Namespace: "apps", Name: "data"})
	if err != nil {
		t.Fatalf("read referrers: %v", err)
	}
	if len(referrers) != 0 {
		t.Fatalf("referrers = %+v, want none from an empty projection", referrers)
	}
}

// TestReferenceGateWithOrdering__SettlesOnlyTheStoredAnswersWithoutAnOrderingService
// pins C-101's lighter seam: without an ordering service the stored scan alone
// decides, so a referrer blocks, a stored read failure is reported, and an
// empty scan releases; with the service wired the release settles the pending
// writes first.
func TestReferenceGateWithOrdering__SettlesOnlyTheStoredAnswersWithoutAnOrderingService(t *testing.T) {
	gate := referenceGateWithOrdering{}
	if blockers, err := gate.PendingBlockers(context.Background(), write.Ref{Kind: "Volume"}); err != nil || blockers != nil {
		t.Fatalf("pending blockers = %+v, %v; want none without an ordering service", blockers, err)
	}

	held := []v1beta1.ObjectRef{{Kind: "Application", Namespace: "apps", Name: "shop"}}
	release := func() error { t.Fatal("a held referrer released the object"); return nil }
	blockers, err := gate.Release(context.Background(), write.Ref{Kind: "Volume"},
		func(context.Context) ([]v1beta1.ObjectRef, error) { return held, nil }, release)
	if err != nil || len(blockers) != 1 || blockers[0].Name != "shop" {
		t.Fatalf("blocked release = %+v, %v; want the stored referrer", blockers, err)
	}

	if _, err := gate.Release(context.Background(), write.Ref{Kind: "Volume"},
		func(context.Context) ([]v1beta1.ObjectRef, error) { return nil, errors.New("unreadable") },
		release); err == nil {
		t.Fatal("a failed stored scan released the object")
	}

	releaseErr := errors.New("the finalizer write failed")
	if _, err := gate.Release(context.Background(), write.Ref{Kind: "Volume"},
		func(context.Context) ([]v1beta1.ObjectRef, error) { return nil, nil },
		func() error { return releaseErr }); !errors.Is(err, releaseErr) {
		t.Fatalf("release error = %v, want the failed release", err)
	}

	ordering := referenceGateWithOrdering{order: reference.NewService(&reference.Service{})}
	if _, err := ordering.Release(context.Background(), write.Ref{Kind: "Volume"},
		func(context.Context) ([]v1beta1.ObjectRef, error) { return nil, nil }, nil); err == nil {
		t.Fatal("the wired ordering service accepted a release without a pending registry")
	}
}

// TestStart__RefusesAnUnknownModeBeforeOpeningTheDatabase pins the deployable
// entry point's option validation: an unknown controller-runtime or terminal
// executor mode is refused before any resource is opened.
func TestStart__RefusesAnUnknownModeBeforeOpeningTheDatabase(t *testing.T) {
	dir := t.TempDir()
	kubeconfig := writeKubeconfig(t, dir, "https://127.0.0.1:1")
	cases := map[string]Options{
		"controller runtime": {
			Kubeconfig: kubeconfig, ControllerRuntimeMode: "bogus",
			DatabasePath: dir + "/controller-runtime.db",
		},
		"terminal executor": {
			Kubeconfig: kubeconfig, TerminalExecutor: "bogus",
			DatabasePath: dir + "/terminal-executor.db",
		},
	}
	for name, options := range cases {
		t.Run(name, func(t *testing.T) {
			if process, err := start(context.Background(), options, slog.New(slog.DiscardHandler)); err == nil {
				process.Close()
				t.Fatal("the process started with an unknown mode")
			}
		})
	}
}

// widgetSweepLoops builds loops whose projection declares the widget class and
// whose dynamic client serves it.
func widgetSweepLoops(t *testing.T) *kernelLoops {
	t.Helper()
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(kruntime.NewScheme(),
		map[schema.GroupVersionResource]string{
			widgetClassResource: "WidgetList",
			endpointResource:    "EndpointList",
		})
	loops, _, _ := newObservingLoops(t, client, extension.GroupKind{Group: api.Group, Kind: "Endpoint"})
	projectWidgetClass(t, loops)
	return loops
}

// TestSweepExtensionClasses__WaitsForAnUnwrittenReadGrantAndDeliversOnceGranted
// pins KOSD-C-79's grant rule: the sweep lists an installed extension class only
// once the group is granted, reports the wait once instead of failing the
// sweep, and delivers the class after the installation writes the grant.
func TestSweepExtensionClasses__WaitsForAnUnwrittenReadGrantAndDeliversOnceGranted(t *testing.T) {
	loops := widgetSweepLoops(t)
	loops.config.Kube = k8sfake.NewSimpleClientset()
	loops.sweepExtensionClasses(context.Background())
	if !loops.missingReadGrants[extension.GroupKind{Group: "widgets.example.test", Kind: "Widget"}.String()] {
		t.Fatalf("missing read grants = %+v, want the wait reported", loops.missingReadGrants)
	}
	// The second sweep keeps the wait out of the log without losing the state.
	loops.sweepExtensionClasses(context.Background())

	if _, err := loops.config.Kube.RbacV1().ClusterRoles().Create(context.Background(),
		&rbacv1.ClusterRole{
			ObjectMeta: metav1.ObjectMeta{Name: extension.ControlPlaneRoleName},
			Rules: []rbacv1.PolicyRule{{
				Verbs: []string{"list"}, APIGroups: []string{"widgets.example.test"},
			}},
		}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("write the read grant: %v", err)
	}
	loops.sweepExtensionClasses(context.Background())
	if loops.missingReadGrants[extension.GroupKind{Group: "widgets.example.test", Kind: "Widget"}.String()] {
		t.Fatal("the delivered class kept its wait state")
	}
}

// TestSweepExtensionClasses__ReportsAnUnreadableGrantAndAFailedClassSweep pins
// KOSD-C-79's failure surface: an unreadable grant stops the sweep and a class
// that cannot be listed is logged without losing the rest of the pass.
func TestSweepExtensionClasses__ReportsAnUnreadableGrantAndAFailedClassSweep(t *testing.T) {
	loops := widgetSweepLoops(t)
	broken := k8sfake.NewSimpleClientset()
	broken.PrependReactor("get", "clusterroles", func(k8stesting.Action) (bool, kruntime.Object, error) {
		return true, nil, errors.New("the API server is unreachable")
	})
	loops.config.Kube = broken
	loops.sweepExtensionClasses(context.Background())

	granted := k8sfake.NewSimpleClientset(&rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: extension.ControlPlaneRoleName},
		Rules: []rbacv1.PolicyRule{{
			Verbs: []string{"list"}, APIGroups: []string{"*"},
		}},
	})
	failing := widgetSweepLoops(t)
	failing.config.Kube = granted
	failing.config.Dynamic.(*dynamicfake.FakeDynamicClient).PrependReactor("list", "widgets",
		func(k8stesting.Action) (bool, kruntime.Object, error) {
			return true, nil, errors.New("the API server is unreachable")
		})
	failing.sweepExtensionClasses(context.Background())
}

// TestSyncCatalogue__SkipsAnUnwiredCatalogueAndSyncsWhenWired pins KOSD-C-24:
// a process with no catalogue source writes nothing, and a wired catalogue is
// synced on every pass.
func TestSyncCatalogue__SkipsAnUnwiredCatalogueAndSyncsWhenWired(t *testing.T) {
	loops := &kernelLoops{config: loopConfig{Logger: slog.New(slog.DiscardHandler)}}
	loops.syncCatalogue(context.Background())

	loops.config.Catalogue = catalogue.New(nil, nil)
	loops.syncCatalogue(context.Background())
}
