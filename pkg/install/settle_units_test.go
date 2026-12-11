package install

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/markers"
)

// settleResources is the discovered shape of the window tests: the kernel
// Application class plus the job and claim classes C-15 observes.
func settleResources() []*metav1.APIResourceList {
	return []*metav1.APIResourceList{
		{GroupVersion: api.Group + "/v1beta1", APIResources: []metav1.APIResource{
			{Name: "applications", Kind: "Application", Namespaced: true, Verbs: metav1.Verbs{"get", "list", "watch"}},
			{Name: "systemcomponents", Kind: "SystemComponent", Namespaced: false, Verbs: metav1.Verbs{"get", "list", "watch"}},
		}},
		{GroupVersion: "batch/v1", APIResources: []metav1.APIResource{
			{Name: "jobs", Kind: "Job", Namespaced: true, Verbs: metav1.Verbs{"get", "list", "watch"}},
		}},
		{GroupVersion: "v1", APIResources: []metav1.APIResource{
			{Name: "persistentvolumeclaims", Kind: "PersistentVolumeClaim", Namespaced: true, Verbs: metav1.Verbs{"get", "list", "watch"}},
		}},
	}
}

// settleApplication builds one kernel object whose conditions are given as
// unstructured entries; nil leaves the status empty.
func settleApplication(name string, conditions []any) *unstructured.Unstructured {
	object := map[string]any{
		"apiVersion": api.Group + "/v1beta1", "kind": "Application",
		"metadata": map[string]any{"name": name, "namespace": "apps"},
	}
	if conditions != nil {
		object["status"] = map[string]any{"conditions": conditions}
	}
	return &unstructured.Unstructured{Object: object}
}

// settleCondition builds one status condition.
func settleCondition(conditionType, status string) map[string]any {
	return map[string]any{"type": conditionType, "status": status}
}

// settleConditionWithReason builds one condition carrying its reason and the
// generation it observed.
func settleConditionWithReason(conditionType, status, reason string, observedGeneration int64) map[string]any {
	return map[string]any{
		"type": conditionType, "status": status, "reason": reason,
		"observedGeneration": observedGeneration,
	}
}

// settleComponent builds one cluster-scoped system component.
func settleComponent(name string, labels map[string]any, conditions []any) *unstructured.Unstructured {
	metadata := map[string]any{"name": name}
	if labels != nil {
		metadata["labels"] = labels
	}
	object := map[string]any{
		"apiVersion": api.Group + "/v1beta1", "kind": "SystemComponent",
		"metadata": metadata,
	}
	if conditions != nil {
		object["status"] = map[string]any{"conditions": conditions}
	}
	return &unstructured.Unstructured{Object: object}
}

// settleJob builds one batch job in the namespace the window lists.
func settleJob(namespace, name string, active any) *unstructured.Unstructured {
	object := map[string]any{
		"apiVersion": "batch/v1", "kind": "Job",
		"metadata": map[string]any{"name": name, "namespace": namespace},
	}
	if active != nil {
		object["status"] = map[string]any{"active": active}
	}
	return &unstructured.Unstructured{Object: object}
}

// settleClaim builds one claim, with or without the KOS attribution marker.
func settleClaim(namespace, name, phase string, managed bool) *unstructured.Unstructured {
	metadata := map[string]any{"name": name, "namespace": namespace}
	if managed {
		metadata["labels"] = map[string]any{markers.ManagedBy: "kosd"}
	}
	object := map[string]any{"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": metadata}
	if phase != "" {
		object["status"] = map[string]any{"phase": phase}
	}
	return &unstructured.Unstructured{Object: object}
}

// KOSD-TC-120 / KOSD-AC-59
func TestSettled__reportsTheFirstObservationPointThatIsNotClear(t *testing.T) {
	cases := []struct {
		name         string
		prepare      func(*dynamicfake.FakeDynamicClient)
		objects      []runtime.Object
		wantReason   string
		wantError    string
		extensionSet []schema.GroupKind
	}{
		{
			name: "reconciled and every positive condition holds",
			objects: []runtime.Object{
				settleApplication("shop", []any{settleCondition("Reconciled", "True"), settleCondition("Dependencies", "True")}),
				settleJob(markers.ManagedBy, "finished", int64(0)),
				settleClaim("apps", "data", "Bound", true),
			},
		},
		{
			name:    "object without conditions carries no observation point",
			objects: []runtime.Object{settleApplication("shop", nil)},
		},
		{
			name:       "object that did not reconcile",
			objects:    []runtime.Object{settleApplication("shop", []any{settleCondition("Reconciled", "False")})},
			wantReason: "Application shop is Reconciled=False",
		},
		{
			name:       "failure condition that is false",
			objects:    []runtime.Object{settleApplication("shop", []any{settleCondition("Reconciled", "True"), settleCondition("Dependencies", "False")})},
			wantReason: "reports Dependencies=False",
		},
		{
			name:       "conditions without a usable entry",
			objects:    []runtime.Object{settleApplication("shop", []any{"not-a-condition"})},
			wantReason: "Reconciled=Unknown",
		},
		{
			name: "condition fields that are not strings",
			objects: []runtime.Object{settleApplication("shop", []any{map[string]any{
				"type": int64(1), "status": false,
			}})},
			wantReason: "Reconciled=Unknown",
		},
		{
			name:       "running KOS job",
			objects:    []runtime.Object{settleJob(markers.ManagedBy, "migrate", int64(1))},
			wantReason: "job managed-by/migrate is still running",
		},
		{
			name:       "pending KOS claim",
			objects:    []runtime.Object{settleClaim("apps", "data", "Pending", true)},
			wantReason: "claim apps/data is pending",
		},
		{
			name:       "claim with no phase yet",
			objects:    []runtime.Object{settleClaim("apps", "data", "", true)},
			wantReason: "claim apps/data is pending",
		},
		{
			name:    "pending claim outside KOS attribution is not observed",
			objects: []runtime.Object{settleClaim("apps", "data", "Pending", false)},
		},
		{
			name: "an unmanaged component's diagnostic does not hold the window",
			objects: []runtime.Object{settleComponent("stray", nil, []any{
				settleConditionWithReason(api.ConditionReconciled, "False", "UnmanagedComponent", 3),
			})},
		},
		{
			name: "a historical diagnostic on a still unmanaged component does not hold the window",
			objects: []runtime.Object{settleComponent("stray", map[string]any{markers.Declined: "true"}, []any{
				settleConditionWithReason(api.ConditionReconciled, "False", "UnmanagedComponent", 1),
			})},
		},
		{
			name: "the same reason on a managed component holds the window",
			objects: []runtime.Object{settleComponent("stray", map[string]any{markers.ManagedBy: "kosd"}, []any{
				settleConditionWithReason(api.ConditionReconciled, "False", "UnmanagedComponent", 3),
			})},
			wantReason: "SystemComponent stray is Reconciled=False",
		},
		{
			name: "the same reason on an adopted component holds the window",
			objects: []runtime.Object{settleComponent("stray", map[string]any{
				markers.AdoptedBy: "alice", markers.AdoptionReason: "confirmed",
			}, []any{
				settleConditionWithReason(api.ConditionReconciled, "False", "UnmanagedComponent", 3),
			})},
			wantReason: "SystemComponent stray is Reconciled=False",
		},
		{
			name: "an undecidable attribution holds the window",
			objects: []runtime.Object{settleComponent("stray", map[string]any{
				markers.ManagedBy: "kosd", markers.AdoptedBy: "alice",
			}, []any{
				settleConditionWithReason(api.ConditionReconciled, "False", "UnmanagedComponent", 3),
			})},
			wantReason: "SystemComponent stray is Reconciled=False",
		},
		{
			name: "another blocked reason on an unmanaged component holds the window",
			objects: []runtime.Object{settleComponent("stray", nil, []any{
				settleConditionWithReason(api.ConditionReconciled, "False", "PackageMissing", 3),
			})},
			wantReason: "SystemComponent stray is Reconciled=False",
		},
		{
			name: "another false condition still holds the window",
			objects: []runtime.Object{settleComponent("stray", nil, []any{
				settleConditionWithReason(api.ConditionReconciled, "False", "UnmanagedComponent", 3),
				settleCondition("Dependencies", "False"),
			})},
			wantReason: "reports Dependencies=False",
		},
		{
			name: "conditions that are not a list",
			objects: []runtime.Object{&unstructured.Unstructured{Object: map[string]any{
				"apiVersion": api.Group + "/v1beta1", "kind": "Application",
				"metadata": map[string]any{"name": "shop", "namespace": "apps"},
				"status":   map[string]any{"conditions": "not-a-list"},
			}}},
			wantError: "conditions",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			world := newUnitWorld(t, settleResources(), testCase.objects, nil, nil)
			if testCase.prepare != nil {
				testCase.prepare(world.dynamic)
			}
			reason, err := settled(context.Background(), world.dynamic, world.discovery, testCase.extensionSet)
			if testCase.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), testCase.wantError) {
					t.Fatalf("settled() error = %v, want one naming %q", err, testCase.wantError)
				}
				return
			}
			if err != nil {
				t.Fatalf("settled(): %v", err)
			}
			if testCase.wantReason == "" && reason != "" {
				t.Fatalf("settled() reason = %q, want the window clear", reason)
			}
			if testCase.wantReason != "" && !strings.Contains(reason, testCase.wantReason) {
				t.Fatalf("settled() reason = %q, want one naming %q", reason, testCase.wantReason)
			}
		})
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestWaitSettled__returnsWhenTheWindowIsClear(t *testing.T) {
	world := newUnitWorld(t, settleResources(), []runtime.Object{
		settleApplication("shop", []any{settleCondition("Reconciled", "True")}),
	}, nil, nil)
	polls := 0
	if err := WaitSettled(context.Background(), world.dynamic, world.discovery, nil, time.Second, func(context.Context, time.Duration) error {
		polls++
		return nil
	}); err != nil {
		t.Fatalf("WaitSettled() = %v, want the settled window", err)
	}
	if polls != 0 {
		t.Fatalf("WaitSettled() polled %d times, want the settled window observed immediately", polls)
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestWaitSettled__failsAnObjectThatNeverSettles(t *testing.T) {
	world := newUnitWorld(t, settleResources(), []runtime.Object{
		settleApplication("shop", []any{settleCondition("Reconciled", "False")}),
	}, nil, nil)
	err := WaitSettled(context.Background(), world.dynamic, world.discovery, nil, time.Nanosecond, nil)
	if err == nil || !strings.Contains(err.Error(), "did not settle") || !strings.Contains(err.Error(), "Application shop") {
		t.Fatalf("WaitSettled() error = %v, want the unsettled object named", err)
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestWaitSettled__returnsThePollError(t *testing.T) {
	world := newUnitWorld(t, settleResources(), []runtime.Object{
		settleApplication("shop", []any{settleCondition("Reconciled", "False")}),
	}, nil, nil)
	stop := errors.New("poll stopped")
	err := WaitSettled(context.Background(), world.dynamic, world.discovery, nil, time.Minute, func(context.Context, time.Duration) error {
		return stop
	})
	if !errors.Is(err, stop) {
		t.Fatalf("WaitSettled() error = %v, want the poll error", err)
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestWaitSettled__returnsDiscoveryFailures(t *testing.T) {
	discoveryErr := unitDiscovery{err: errors.New("discovery down")}
	if err := WaitSettled(context.Background(), nil, discoveryErr, nil, time.Second, nil); err == nil || !strings.Contains(err.Error(), "discover objects") {
		t.Fatalf("WaitSettled() error = %v, want the discovery failure", err)
	}
	if _, err := reconcilableResources(nil, nil); err == nil || !strings.Contains(err.Error(), "needs discovery") {
		t.Fatalf("reconcilableResources(nil) error = %v, want a discovery requirement", err)
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestSettled__returnsAListFailure(t *testing.T) {
	world := newUnitWorld(t, settleResources(), nil, nil, nil)
	world.dynamic.PrependReactor("list", "applications", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("list refused")
	})
	if _, err := settled(context.Background(), world.dynamic, world.discovery, nil); err == nil || !strings.Contains(err.Error(), "list applications") {
		t.Fatalf("settled() error = %v, want the list failure", err)
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestReconcilableResources__includesKernelAndDeclaredExtensionClasses(t *testing.T) {
	lists := []*metav1.APIResourceList{
		{GroupVersion: api.Group + "/v1beta1", APIResources: []metav1.APIResource{
			{Name: "applications", Kind: "Application", Namespaced: true},
		}},
		{GroupVersion: "widgets.example.test/v1", APIResources: []metav1.APIResource{
			{Name: "widgets", Kind: "Widget", Namespaced: true},
			{Name: "widgets/status", Kind: "Widget", Namespaced: true},
		}},
		{GroupVersion: "other.example.test/v1", APIResources: []metav1.APIResource{
			{Name: "gadgets", Kind: "Gadget", Namespaced: true},
		}},
	}
	resources, err := reconcilableResources(unitDiscovery{lists: lists}, []schema.GroupKind{{Group: "widgets.example.test", Kind: "Widget"}})
	if err != nil {
		t.Fatalf("reconcilableResources(): %v", err)
	}
	if len(resources) != 2 || resources[0].Kind != "Application" || resources[1].Kind != "Widget" {
		t.Fatalf("resources = %+v, want the kernel and declared extension classes only", resources)
	}
	if resources[1].GVR.Group != "widgets.example.test" || resources[1].GVR.Version != "v1" {
		t.Fatalf("extension resource = %+v, want the discovered group version", resources[1])
	}
	if _, err := reconcilableResources(unitDiscovery{lists: []*metav1.APIResourceList{{GroupVersion: "bad//"}}}, nil); err == nil {
		t.Fatal("reconcilableResources() accepted a malformed group version")
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestWaitQuiet__requiresAWindowWithoutSubjectWrites(t *testing.T) {
	noWrite := &unitAudit{}
	if err := WaitQuiet(context.Background(), noWrite, []string{"installer"}, 100*time.Millisecond); err != nil {
		t.Fatalf("WaitQuiet() without writes = %v, want the quiet window", err)
	}
	if noWrite.calls < 2 {
		t.Fatalf("audit calls = %d, want the wait to poll the quiet period", noWrite.calls)
	}

	// A write by a judged subject restarts the quiet period: it cannot finish
	// before the context deadline, while the same window without it can.
	write := &unitAudit{events: []AuditEvent{{User: "installer", At: time.Now().Add(200 * time.Millisecond)}}}
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	if err := WaitQuiet(ctx, write, []string{"installer"}, 100*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitQuiet() with a subject write = %v, want the window restarted past the deadline", err)
	}

	// A write by a subject outside the installation does not restart it.
	stranger := &unitAudit{events: []AuditEvent{{User: "stranger", At: time.Now()}}}
	if err := WaitQuiet(context.Background(), stranger, []string{"installer"}, 100*time.Millisecond); err != nil {
		t.Fatalf("WaitQuiet() with an unjudged write = %v, want the quiet window", err)
	}
	if stranger.calls < 2 {
		t.Fatalf("audit calls = %d, want the unjudged write to leave the quiet period running", stranger.calls)
	}

	unavailable := &unitAudit{err: ErrAuditUnavailable}
	if err := WaitQuiet(context.Background(), unavailable, []string{"installer"}, time.Millisecond); !IsUnavailable(err) {
		t.Fatalf("WaitQuiet() error = %v, want an unavailable measurement", err)
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestWaitQuiet__stopsWhenTheContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := WaitQuiet(ctx, &unitAudit{}, []string{"installer"}, 100*time.Millisecond); !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitQuiet() error = %v, want the context cancellation", err)
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestIsUnavailable__recognisesWrappedAuditErrors(t *testing.T) {
	if IsUnavailable(nil) {
		t.Fatal("IsUnavailable(nil) = true")
	}
	if !IsUnavailable(ErrAuditUnavailable) {
		t.Fatal("IsUnavailable(ErrAuditUnavailable) = false")
	}
	if !IsUnavailable(errors.Join(errors.New("context"), ErrAuditUnavailable)) {
		t.Fatal("IsUnavailable() missed a joined audit error")
	}
	if IsUnavailable(errors.New("another failure")) {
		t.Fatal("IsUnavailable() accepted an unrelated error")
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestRunningJobsAndPendingClaims__returnUnreadableStatusFields(t *testing.T) {
	world := newUnitWorld(t, settleResources(), []runtime.Object{
		settleJob(markers.ManagedBy, "running", "not-a-number"),
	}, nil, nil)
	if _, err := runningJobs(context.Background(), world.dynamic, world.discovery); err == nil || !strings.Contains(err.Error(), "active") {
		t.Fatalf("runningJobs() error = %v, want the unreadable active count", err)
	}

	world = newUnitWorld(t, settleResources(), []runtime.Object{
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "PersistentVolumeClaim",
			"metadata": map[string]any{"name": "data", "namespace": "apps", "labels": map[string]any{markers.ManagedBy: "kosd"}},
			"status":   map[string]any{"phase": int64(1)},
		}},
	}, nil, nil)
	if _, err := pendingClaims(context.Background(), world.dynamic, world.discovery); err == nil || !strings.Contains(err.Error(), "phase") {
		t.Fatalf("pendingClaims() error = %v, want the unreadable claim phase", err)
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestPreferredResource__returnsTheDiscoveryFailure(t *testing.T) {
	_, _, err := preferredResource(unitDiscovery{err: errors.New("discovery down")}, "batch", "Job")
	if err == nil || !strings.Contains(err.Error(), "discover Job") {
		t.Fatalf("preferredResource() error = %v, want the discovery failure", err)
	}
}
