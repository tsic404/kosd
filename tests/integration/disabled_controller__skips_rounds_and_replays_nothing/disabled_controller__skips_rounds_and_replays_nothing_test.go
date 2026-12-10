// Package disabled_controller verifies KOSD-AC-77's activation, disable and deletion
// timing: activation backfills every managed object once, a disabled component
// starts no round and the changes made while disabled are not replayed, a
// re-enabled component first reconciles each managed object once, a referenced
// object's deletion stays blocked until the reference is gone, and an object
// that disappears still gets one round that reads it as absent (KOSD-C-19,
// KOSD-C-79, KOSD-C-80).
package disabled_controller

import (
	"context"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/pkg/state"
	"github.com/tsic404/kosd/tests/integration/harness"
)

const (
	entryGroup      = "desktop.example.test"
	entryVersion    = "v1"
	entryKind       = "DesktopEntry"
	entryPlural     = "desktopentries"
	entryNamespace  = "desktop"
	entryExtension  = "thirdparty.desktop"
	entryComponent  = "desktop"
	targetNamespace = "apps"
	definitionRef   = "plain"
	wait            = 20 * time.Second
)

// declaration serves one product class whose objects may reference an
// application; the controller manages that class and observes applications.
func declaration() extension.Declaration {
	return extension.Declaration{
		Identifier: entryExtension,
		Version:    "1.0.0",
		APIGroup:   entryGroup,
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: entryGroup, Kind: entryKind, Resource: entryPlural,
				Versions: []string{entryVersion}, Namespaced: true,
				References: []extension.Reference{{Path: "spec.applicationRef", Group: api.Group, Kind: "Application"}},
			}},
			Controllers: []extension.Controller{{
				ID:      "entry",
				Manages: []extension.GroupKind{{Group: entryGroup, Kind: entryKind}},
				Observes: []extension.GroupKind{{
					Group: api.Group, Kind: "Application",
				}},
				Scope: extension.WriteScope{
					Groups: []string{entryGroup},
					Kinds:  []extension.GroupKind{{Group: entryGroup, Kind: entryKind}},
				},
			}},
		},
	}
}

// absent records which observed objects a round could no longer read.
type absent struct {
	mu    sync.Mutex
	names map[string]bool
}

func (a *absent) record(cluster *harness.Cluster, request reconcile.Request) {
	if request.Kind != "Application" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := cluster.Dynamic.Resource(resourceOfApplication()).Namespace(harness.Namespace).
		Get(ctx, request.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		a.mu.Lock()
		a.names[request.Name] = true
		a.mu.Unlock()
	}
}

func (a *absent) has(name string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.names[name]
}

// TestDisabledController__skips_rounds_and_replays_nothing runs the observed controller over
// the same extension package the control plane installs, then checks the timing
// rules against real objects.
func TestDisabledController__skips_rounds_and_replays_nothing(t *testing.T) {
	cluster := harness.Start(t)
	cluster.EnsureNamespace(t, targetNamespace)
	cluster.EnsureNamespace(t, entryNamespace)
	cluster.EnsureNamespace(t, api.SystemNamespace)
	cluster.InstallCRD(t, entryGroup, entryVersion, entryKind, entryPlural, true)
	cluster.InstallDefinition(t, harness.Definition(t, definitionRef, nil))

	referenceGate := cluster.StartReferenceGate(t)
	installed := cluster.InstallPackage(t, entryComponent, declaration(), extension.MemoryArtifacts{})
	referenceGate.Use(installed.Registry())
	applicationController := cluster.ApplicationController(t, app.Options{
		References: extension.ReferenceGate{Dynamic: cluster.Dynamic, Registry: installed.Registry()},
	})

	recorder := harness.NewRecordedController()
	gone := &absent{names: map[string]bool{}}
	recorder.OnRound(func(_ context.Context, request reconcile.Request) { gone.record(cluster, request) })
	controllers := extension.NewControllerSet(2)
	register := func() {
		if err := controllers.Register(entryComponent, declaration().Contributions.Controllers[0], recorder); err != nil {
			t.Fatalf("register the controller: %v", err)
		}
	}
	register()
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	done := make(chan struct{})
	go func() {
		defer close(done)
		controllers.Run(ctx)
	}()
	defer func() {
		stop()
		<-done
	}()

	// One managed object exists before activation, another appears later; the
	// first ready pass reconciles the first exactly once.
	createEntry(t, cluster, "entry-a", nil)
	syncManaged(t, cluster, controllers)
	recorder.WaitForObject(t, "entry-a", wait)
	createEntry(t, cluster, "entry-b", nil)
	syncManaged(t, cluster, controllers)
	recorder.WaitForObject(t, "entry-b", wait)
	if rounds := countKind(recorder.Rounds(), entryKind); rounds != 2 {
		t.Fatalf("activation rounds = %d, want one per managed object", rounds)
	}

	// Seed the observation baseline; only later application changes are
	// delivered.
	syncObserved(t, cluster, controllers, applications(t, cluster))
	quietApplication(t, cluster, applicationController, "lorry")
	syncObserved(t, cluster, controllers, applications(t, cluster))
	recorder.WaitForObject(t, "lorry", wait)

	// An object that disappears still gets a round, and that round reads it as
	// absent (KOSD-C-79).
	quietApplication(t, cluster, applicationController, "ghost")
	syncObserved(t, cluster, controllers, applications(t, cluster))
	recorder.WaitForObject(t, "ghost", wait)
	ghostBefore := len(recorder.Rounds())
	harness.Delete(t, cluster, "Application", "ghost")
	harness.Eventually(t, 15*time.Second, "the application to be gone", func() bool {
		cluster.ApplicationRound(t, applicationController, "ghost")
		_, err := cluster.Direct(t, api.Group, v1beta1.GroupVersion.Version, "Application", harness.Namespace).
			Get(context.Background(), "ghost", metav1.GetOptions{})
		return apierrors.IsNotFound(err)
	})
	syncObserved(t, cluster, controllers, applications(t, cluster))
	recorder.WaitForRounds(t, ghostBefore+1, wait)
	recorder.WaitIdle(t, wait)
	if !gone.has("ghost") {
		t.Fatalf("the disappearance round did not read ghost as absent: %v", recorder.Rounds())
	}

	// Disable: no new round, and a change made while disabled is not replayed
	// on re-enable (KOSD-C-80).
	controllers.Unregister(entryComponent)
	disabledAt := len(recorder.Rounds())
	quietApplication(t, cluster, applicationController, "quiet")
	syncObserved(t, cluster, controllers, applications(t, cluster))
	time.Sleep(500 * time.Millisecond)
	if got := len(recorder.Rounds()); got != disabledAt {
		t.Fatalf("a disabled controller ran %d rounds", got-disabledAt)
	}

	// Re-enable: every managed object is reconciled once, and the changes made
	// while disabled are not delivered.
	before := len(recorder.Rounds())
	register()
	syncManaged(t, cluster, controllers)
	syncObserved(t, cluster, controllers, applications(t, cluster))
	recorder.WaitForRounds(t, before+2, wait)
	reenabled := countKind(recorder.Rounds(), entryKind)
	if reenabled != 4 {
		t.Fatalf("managed rounds after re-enable = %d, want one more per managed object", reenabled)
	}
	for _, round := range recorder.Rounds() {
		if round.Name == "quiet" {
			t.Fatal("the change made while disabled was replayed on re-enable")
		}
	}

	// A new change after re-enable is delivered again.
	syncObserved(t, cluster, controllers, applications(t, cluster))
	quietApplication(t, cluster, applicationController, "fresh")
	syncObserved(t, cluster, controllers, applications(t, cluster))
	recorder.WaitForObject(t, "fresh", wait)

	// A referenced object's deletion stays blocked until the reference is gone
	// (KOSD-C-19).
	quietApplication(t, cluster, applicationController, "held")
	createEntry(t, cluster, "holder", cluster.ReferenceBasis(t,
		api.Group+"/"+v1beta1.GroupVersion.Version, "Application", harness.Namespace, "held"))
	if err := cluster.Direct(t, api.Group, v1beta1.GroupVersion.Version, "Application", harness.Namespace).
		Delete(context.Background(), "held", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete the referenced application: %v", err)
	}
	cluster.ApplicationRound(t, applicationController, "held")
	if phase := cluster.ApplicationPhase(t, "held"); phase != app.PhaseUninstalling {
		t.Fatalf("phase = %q, want %q while the reference exists", phase, app.PhaseUninstalling)
	}
	stored := cluster.Get(t, v1beta1.GroupVersion.Version, "Application", "held")
	if !contains(stored.GetFinalizers(), app.Finalizer) {
		t.Fatal("the uninstall gate was released while the reference still exists")
	}
	status := cluster.ApplicationStatusOf(t, "held")
	condition, blocked := state.Find(status.Conditions, app.ConditionUninstallBlocked)
	if !blocked || condition.Status != metav1.ConditionTrue {
		t.Fatalf("UninstallBlocked = %+v, want True: %+v", condition, status.Conditions)
	}
	if status.Uninstall == nil || len(status.Uninstall.Blocked) != 1 ||
		status.Uninstall.Blocked[0].Name != "holder" {
		t.Fatalf("blocked = %+v, want exactly the holder entry", status.Uninstall)
	}

	// Removing the reference finishes the deletion.
	if err := cluster.ExtensionResource(entryGroup, entryVersion, entryPlural, entryNamespace).
		Delete(context.Background(), "holder", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete the referencing entry: %v", err)
	}
	harness.Eventually(t, 15*time.Second, "the application to be gone", func() bool {
		cluster.ApplicationRound(t, applicationController, "held")
		_, err := cluster.Direct(t, api.Group, v1beta1.GroupVersion.Version, "Application", harness.Namespace).
			Get(context.Background(), "held", metav1.GetOptions{})
		return apierrors.IsNotFound(err)
	})
}

// quietApplication creates one application and settles it to Ready without
// observing it; the case drives observation explicitly.
func quietApplication(t *testing.T, cluster *harness.Cluster, controller *app.Controller, name string) {
	t.Helper()
	cluster.CreateApplication(t, name, definitionRef, targetNamespace)
	if phase := cluster.SettleApplication(t, controller, name, 8); phase != app.PhaseReady {
		t.Fatalf("application %s phase = %q, want %q", name, phase, app.PhaseReady)
	}
}

// createEntry creates one managed product object, optionally naming an
// application.
func createEntry(t *testing.T, cluster *harness.Cluster, name string, reference map[string]any) {
	t.Helper()
	spec := map[string]any{"size": "small"}
	if reference != nil {
		spec["applicationRef"] = reference
	}
	if _, err := cluster.ExtensionResource(entryGroup, entryVersion, entryPlural, entryNamespace).
		Create(context.Background(), &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": entryGroup + "/" + entryVersion,
			"kind":       entryKind,
			"metadata": map[string]any{
				"name": name, "namespace": entryNamespace,
				"labels": map[string]any{"managed-by": "acceptance"},
			},
			"spec": spec,
		}}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create the entry %s: %v", name, err)
	}
}

// applications lists the observed class as the kernel sweep does.
func applications(t *testing.T, cluster *harness.Cluster) []extension.ObjectSnapshot {
	t.Helper()
	items := cluster.List(t, v1beta1.GroupVersion.Version, "Application")
	snapshots := make([]extension.ObjectSnapshot, 0, len(items))
	for _, item := range items {
		snapshots = append(snapshots, extension.ObjectSnapshot{
			Namespace: item.GetNamespace(), Name: item.GetName(),
			Fingerprint: item.GetResourceVersion(),
		})
	}
	return snapshots
}

// entries lists the managed class as the kernel sweep does.
func entries(t *testing.T, cluster *harness.Cluster) []extension.ObjectSnapshot {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	list, err := cluster.ExtensionResource(entryGroup, entryVersion, entryPlural, entryNamespace).
		List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list entries: %v", err)
	}
	snapshots := make([]extension.ObjectSnapshot, 0, len(list.Items))
	for index := range list.Items {
		item := &list.Items[index]
		snapshots = append(snapshots, extension.ObjectSnapshot{
			Namespace: item.GetNamespace(), Name: item.GetName(),
			Fingerprint: item.GetResourceVersion(),
		})
	}
	return snapshots
}

func syncManaged(t *testing.T, cluster *harness.Cluster, controllers *extension.ControllerSet) {
	t.Helper()
	controllers.SyncManagedClass(entryGroup, entryKind, entries(t, cluster))
}

func syncObserved(t *testing.T, cluster *harness.Cluster, controllers *extension.ControllerSet, snapshots []extension.ObjectSnapshot) {
	t.Helper()
	controllers.SyncObservedClass(api.Group, "Application", snapshots)
}

// countKind counts the rounds for one object class.
func countKind(rounds []harness.ReconcileRound, kind string) int {
	count := 0
	for _, round := range rounds {
		if round.Kind == kind {
			count++
		}
	}
	return count
}

func contains(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

func resourceOfApplication() schema.GroupVersionResource {
	return schema.GroupVersionResource{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "applications"}
}
