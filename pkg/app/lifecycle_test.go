package app

import (
	"context"
	"fmt"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/state"
)

// flowRecord is a one-shot action record bound to the case application.
func flowRecord(action string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      ActionRecordName("uid-1", action),
			"namespace": "kos-system",
			"labels":    map[string]any{ActionLabel: action, ActionOwnerLabel: "uid-1"},
		},
		"data": map[string]any{ActionDataKey: "default/web"},
	}}
}

// TestRecordFailure__SchedulesTheBoundedBackoffAndKeepsInstalling covers
// KOSD-TC-55 / KOSD-AC-27: the first retryable failure spends one attempt,
// stays Installing and schedules the next attempt at the initial backoff.
func TestRecordFailure__SchedulesTheBoundedBackoffAndKeepsInstalling(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	application := flowApplication(t, nil)
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseInstalling},
	}
	store := &flowStore{}
	controller := NewController(store, Options{})

	result, err := controller.recordFailure(context.Background(), application, now, "the claim is not bound")
	if err != nil {
		t.Fatalf("record the failure: %v", err)
	}
	if result.RequeueAfter != InitialBackoff {
		t.Fatalf("requeue = %v, want %v", result.RequeueAfter, InitialBackoff)
	}
	if store.status == nil {
		t.Fatal("the failed round wrote no status")
	}
	if store.status.RetryCount != 1 || store.status.Phase != PhaseInstalling {
		t.Fatalf("status = %+v, want Installing with one spent attempt", store.status)
	}
	if store.status.NextRetryAt == nil || !store.status.NextRetryAt.Time.Equal(now.Add(InitialBackoff)) {
		t.Fatalf("nextRetryAt = %v, want %v", store.status.NextRetryAt, now.Add(InitialBackoff))
	}
	if store.status.Health.State != v1beta1.HealthStateUnavailable {
		t.Fatalf("health = %q, want %q", store.status.Health.State, v1beta1.HealthStateUnavailable)
	}
	condition := requireCondition(t, store.status, ConditionRetrying)
	if condition.Status != metav1.ConditionTrue || condition.Message != "the claim is not bound" {
		t.Fatalf("Retrying = %+v, want the failure reported", condition)
	}
}

// TestRecordFailure__FifthFailureEndsAutomaticRetries covers KOSD-TC-55 /
// KOSD-AC-27: the fifth failure ends the schedule instead of trying forever.
func TestRecordFailure__FifthFailureEndsAutomaticRetries(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	application := flowApplication(t, nil)
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseInstalling},
		RetryCount:   MaxAttempts - 1,
	}
	store := &flowStore{}
	controller := NewController(store, Options{})

	result, err := controller.recordFailure(context.Background(), application, now, "still failing")
	if err != nil {
		t.Fatalf("record the failure: %v", err)
	}
	if result.RequeueAfter != 0 {
		t.Fatalf("requeue = %v, want no further attempt", result.RequeueAfter)
	}
	if store.status == nil {
		t.Fatal("the failed round wrote no status")
	}
	if store.status.Phase != PhaseFailed || store.status.RetryCount != MaxAttempts {
		t.Fatalf("status = %+v, want %q with %d attempts", store.status, PhaseFailed, MaxAttempts)
	}
	if store.status.NextRetryAt != nil {
		t.Fatalf("nextRetryAt = %v, want no schedule after the budget", store.status.NextRetryAt)
	}
	condition := requireCondition(t, store.status, ConditionFailed)
	if condition.Status != metav1.ConditionTrue {
		t.Fatalf("Failed = %+v, want a True failure", condition)
	}
}

// TestRecordFailure__ReadyRoundKeepsThePhaseAndTheBudget covers KOSD-TC-55 with
// C-08: a re-apply that failed on a Ready application neither rolls the phase
// back nor spends the retry budget.
func TestRecordFailure__ReadyRoundKeepsThePhaseAndTheBudget(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	application := flowApplication(t, nil)
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{
			Phase:  PhaseReady,
			Health: v1beta1.Health{State: v1beta1.HealthStateHealthy},
		},
		RetryCount: 2,
	}
	store := &flowStore{}
	controller := NewController(store, Options{})

	result, err := controller.recordFailure(context.Background(), application, now, "a re-apply failed")
	if err != nil {
		t.Fatalf("record the failure: %v", err)
	}
	if result.RequeueAfter != readyResync {
		t.Fatalf("requeue = %v, want %v", result.RequeueAfter, readyResync)
	}
	if store.status == nil {
		t.Fatal("the failed round wrote no status")
	}
	if store.status.Phase != PhaseReady || store.status.RetryCount != 2 || store.status.NextRetryAt != nil {
		t.Fatalf("status = %+v, want the Ready phase and the untouched budget", store.status)
	}
	if store.status.Health.State != v1beta1.HealthStateHealthy {
		t.Fatalf("health = %q, want the last observed %q", store.status.Health.State, v1beta1.HealthStateHealthy)
	}
}

// TestRetryAction__ResetsTheBudgetOfAFailedApplication covers KOSD-TC-55 /
// KOSD-AC-27: the user retry clears the spent attempt count, returns to
// Installing and consumes its record.
func TestRetryAction__ResetsTheBudgetOfAFailedApplication(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	application := flowApplication(t, nil)
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseFailed},
		RetryCount:   MaxAttempts,
	}
	record := flowRecord(ActionRetry)
	store := &flowStore{}
	controller := NewController(store, Options{})

	result, err := controller.retry(context.Background(), application, record, now)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if result.RequeueAfter != InitialBackoff {
		t.Fatalf("requeue = %v, want %v", result.RequeueAfter, InitialBackoff)
	}
	if store.status == nil {
		t.Fatal("the retry wrote no status")
	}
	if store.status.Phase != PhaseInstalling || store.status.RetryCount != 0 {
		t.Fatalf("status = %+v, want Installing with the budget reset", store.status)
	}
	if store.status.NextRetryAt == nil || !store.status.NextRetryAt.Time.Equal(now.Add(InitialBackoff)) {
		t.Fatalf("nextRetryAt = %v, want %v", store.status.NextRetryAt, now.Add(InitialBackoff))
	}
	if len(store.deleted) != 1 || store.deleted[0].Name != record.GetName() {
		t.Fatalf("deleted = %v, want the consumed retry record", store.deleted)
	}
}

// TestRetryAction__ReopensARolledBackTargetWithoutChangingThePhase covers
// UPDATER-AC-25 / UPDATER-TC-51: retrying a reverted upgrade clears the report
// so the target may be attempted again, and the application stays Ready.
func TestRetryAction__ReopensARolledBackTargetWithoutChangingThePhase(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	application := flowApplication(t, nil)
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{
			Phase: PhaseReady,
			Conditions: []metav1.Condition{
				state.Failure(ConditionUpgradeFailed, application.Generation, ConditionUpgradeFailed, "the hook failed"),
			},
		},
		Upgrade: &v1beta1.UpgradeStatus{Target: "sha256:target", RolledBack: true},
	}
	record := flowRecord(ActionRetry)
	store := &flowStore{}
	controller := NewController(store, Options{})

	result, err := controller.retry(context.Background(), application, record, now)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if result.RequeueAfter != time.Second {
		t.Fatalf("requeue = %v, want %v to let the next round attempt the target", result.RequeueAfter, time.Second)
	}
	if store.status == nil {
		t.Fatal("the retry wrote no status")
	}
	if store.status.Phase != PhaseReady || store.status.Upgrade != nil {
		t.Fatalf("status = %+v, want Ready with the reverted target cleared", store.status)
	}
	if _, found := state.Find(store.status.Conditions, ConditionUpgradeFailed); found {
		t.Fatalf("conditions = %v, want the rollback failure cleared", store.status.Conditions)
	}
	if condition := requireCondition(t, store.status, api.ConditionReconciled); condition.Status != metav1.ConditionTrue {
		t.Fatalf("Reconciled = %+v, want the newly requested attempt applied", condition)
	}
	if len(store.deleted) != 1 {
		t.Fatalf("deleted = %v, want the consumed retry record", store.deleted)
	}
}

// TestRestart__LeavesAFailedApplicationFailedAndOnlyConsumesTheRecord covers
// C-66 with C-33: a restart never leaves Failed; only a retry does.
func TestRestart__LeavesAFailedApplicationFailedAndOnlyConsumesTheRecord(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	application := flowApplication(t, nil)
	application.Status = v1beta1.ApplicationStatus{ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseFailed}}
	record := flowRecord(ActionRestart)
	store := &flowStore{}
	controller := NewController(store, Options{})

	if _, err := controller.restart(context.Background(), application, record, now); err != nil {
		t.Fatalf("restart: %v", err)
	}
	if len(store.deleted) != 1 || store.deleted[0].Name != record.GetName() {
		t.Fatalf("deleted = %v, want only the consumed record", store.deleted)
	}
	if len(store.applies) != 0 {
		t.Fatalf("applied %d objects, want a Failed application left alone", len(store.applies))
	}
	if store.status != nil {
		t.Fatalf("status = %+v, want no status write", store.status)
	}
}

// TestRebuildWorkloads__WritesOnlyTheWorkloadsFromTheBaseline covers
// KOSD-TC-124 / KOSD-AC-61: a restart rebuilds the workload objects it deleted
// from the baseline and writes no entry or data object.
func TestRebuildWorkloads__WritesOnlyTheWorkloadsFromTheBaseline(t *testing.T) {
	deployment := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": map[string]any{"name": "web", "namespace": "apps"},
		"spec":     map[string]any{"replicas": int64(2)},
	}}
	service := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Service",
		"metadata": map[string]any{"name": "web", "namespace": "apps"},
	}}
	render, err := encodeManifests([]*unstructured.Unstructured{deployment, service})
	if err != nil {
		t.Fatalf("encode the baseline: %v", err)
	}
	application := flowApplication(t, nil)
	application.Status.Applied = &v1beta1.AppliedState{Render: render}
	store := &flowStore{}
	controller := NewController(store, Options{})

	if err := controller.rebuildWorkloads(context.Background(), application,
		[]v1beta1.ObjectRef{objectRefOf(deployment)}); err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	if len(store.applies) != 1 {
		t.Fatalf("applied %d objects, want only the deleted workload", len(store.applies))
	}
	if kind := store.applies[0].GetKind(); kind != "Deployment" {
		t.Fatalf("rebuilt kind = %q, want Deployment", kind)
	}
	if replicas, _, _ := unstructured.NestedFieldNoCopy(store.applies[0].Object, "spec", "replicas"); fmt.Sprint(replicas) != "2" {
		t.Fatalf("rebuilt replicas = %v, want the baseline's 2", replicas)
	}
}

// TestUnavailableProviders__ReportsOnlyCrashedProvidersCapabilities covers
// KOSD-TC-56 / C-56: a crashed provider leaves its declaration behind, so the
// dependent application records its capabilities as unavailable.
func TestUnavailableProviders__ReportsOnlyCrashedProvidersCapabilities(t *testing.T) {
	store := &flowStore{listed: []unstructured.Unstructured{
		{Object: map[string]any{
			"apiVersion": "kos.tsic.top/v1beta1", "kind": "Provider",
			"metadata": map[string]any{"name": "crashed"},
			"status":   map[string]any{"health": map[string]any{"state": "Unavailable"}},
			"spec": map[string]any{"capabilities": []any{
				map[string]any{"name": "storage.block"},
				map[string]any{"name": "network.ingress"},
			}},
		}},
		{Object: map[string]any{
			"apiVersion": "kos.tsic.top/v1beta1", "kind": "Provider",
			"metadata": map[string]any{"name": "healthy"},
			"status":   map[string]any{"health": map[string]any{"state": "Healthy"}},
			"spec":     map[string]any{"capabilities": []any{map[string]any{"name": "metrics.basic"}}},
		}},
		{Object: map[string]any{
			"apiVersion": "kos.tsic.top/v1beta1", "kind": "Provider",
			"metadata": map[string]any{"name": "nameless"},
			"status":   map[string]any{"health": map[string]any{"state": "Unavailable"}},
			"spec":     map[string]any{"capabilities": []any{map[string]any{}}},
		}},
	}}
	unavailable, err := storeProviders{store: store}.UnavailableCapabilities(context.Background())
	if err != nil {
		t.Fatalf("read the providers: %v", err)
	}
	if len(unavailable) != 2 || unavailable[0] != "storage.block" || unavailable[1] != "network.ingress" {
		t.Fatalf("unavailable = %v, want the crashed provider's two capabilities only", unavailable)
	}
}

// TestMarkUnavailableProviders__MarksOnlyMatchingRequirements covers KOSD-TC-56
// / C-56: only a requirement the crashed provider serves degrades, and it is
// marked once however many times the provider is listed.
func TestMarkUnavailableProviders__MarksOnlyMatchingRequirements(t *testing.T) {
	comparison := CapabilityResult{}
	requirements := []v1beta1.CapabilityRequirement{
		{Name: "storage.block"},
		{Name: "metrics.basic"},
	}
	markUnavailableProviders(&comparison, []string{"storage.block", "storage.block"}, requirements)
	if len(comparison.Unsatisfied) != 1 || comparison.Unsatisfied[0] != "storage.block.provider-available" {
		t.Fatalf("unsatisfied = %v, want only the served requirement marked once", comparison.Unsatisfied)
	}
	if len(comparison.Missing) != 0 {
		t.Fatalf("missing = %v, want a crashed provider to degrade rather than block", comparison.Missing)
	}
}

// TestResourceProjection__NamesTheLimitRangeWithContainerDefaults covers
// KOSD-TC-125 / KOSD-AC-62: an application that declares nothing is projected
// as unlimited with the namespace LimitRange that supplies container defaults.
func TestResourceProjection__NamesTheLimitRangeWithContainerDefaults(t *testing.T) {
	store := &flowStore{listed: []unstructured.Unstructured{
		{Object: map[string]any{
			"apiVersion": "v1", "kind": "LimitRange",
			"metadata": map[string]any{"name": "pod-defaults"},
			"spec": map[string]any{"limits": []any{map[string]any{
				"type": "Pod", "default": map[string]any{"cpu": "1"},
			}}},
		}},
		{Object: map[string]any{
			"apiVersion": "v1", "kind": "LimitRange",
			"metadata": map[string]any{"name": "container-defaults"},
			"spec": map[string]any{"limits": []any{map[string]any{
				"type": "Container", "defaultRequest": map[string]any{"cpu": "100m"},
			}}},
		}},
	}}
	controller := NewController(store, Options{})
	application := flowApplication(t, nil)

	status, err := controller.resourceStatus(context.Background(), application, &v1beta1.ResourceRequirements{})
	if err != nil {
		t.Fatalf("resource status: %v", err)
	}
	if !status.Unlimited || status.LimitRange != "container-defaults" {
		t.Fatalf("resource status = %+v, want unlimited with the container-defaults LimitRange", status)
	}
}

// TestResourceProjection__ReportsTheDeclaredSetInsteadOfUnlimited covers
// KOSD-TC-125 / KOSD-AC-62: a declared request or limit is projected as the
// effective set, not as the unlimited marker.
func TestResourceProjection__ReportsTheDeclaredSetInsteadOfUnlimited(t *testing.T) {
	controller := NewController(&flowStore{}, Options{})
	application := flowApplication(t, nil)
	resources := &v1beta1.ResourceRequirements{
		Requests: v1beta1.ResourceList{CPU: "100m"},
		Limits:   v1beta1.ResourceList{Memory: "512Mi"},
	}

	status, err := controller.resourceStatus(context.Background(), application, resources)
	if err != nil {
		t.Fatalf("resource status: %v", err)
	}
	if status.Unlimited || status.LimitRange != "" {
		t.Fatalf("resource status = %+v, want the declared set", status)
	}
	if status.Requests.CPU != "100m" || status.Limits.Memory != "512Mi" {
		t.Fatalf("resource status = %+v, want the declared request and limit", status)
	}
}

// TestResourceDefaults__FreezeAtTheFirstInstall covers KOSD-TC-125 / KOSD-AC-62
// with C-32: the package defaults are snapshotted once, so a later definition
// update cannot reach an application that already exists.
func TestResourceDefaults__FreezeAtTheFirstInstall(t *testing.T) {
	definition := flowDefinition(t, "1.0.0", "1")
	definition.Spec.Resources = &v1beta1.ResourceRequirements{
		Requests: v1beta1.ResourceList{CPU: "100m"},
	}
	application := flowApplication(t, nil)

	frozen := resourceDefaults(application, definition)
	if frozen.Requests.CPU != "100m" {
		t.Fatalf("defaults = %+v, want the package's frozen request", frozen)
	}
	frozen.Requests.CPU = "changed-the-frozen-copy"

	definition.Spec.Resources.Requests.CPU = "2"
	application.Status.ResourceDefaults = frozen
	again := resourceDefaults(application, definition)
	if again.Requests.CPU != "changed-the-frozen-copy" {
		t.Fatalf("defaults = %+v, want the snapshot stored on the application", again)
	}
}

// TestConvergeReplicas__TheStopWinsOverAWrittenCount covers KOSD-TC-127 /
// KOSD-AC-61 with C-66: a written replica count is kept in the spec while the
// workload stays at zero during a stop.
func TestConvergeReplicas__TheStopWinsOverAWrittenCount(t *testing.T) {
	deployment := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": map[string]any{"name": "web"},
		"spec": map[string]any{
			"replicas": int64(2),
			"template": map[string]any{"spec": map[string]any{
				"containers": []any{map[string]any{"name": "app"}},
			}},
		},
	}}
	Converge([]*unstructured.Unstructured{deployment}, WorkloadTarget{Paused: true, Replicas: new(int32(5))})
	if replicas, _, _ := unstructured.NestedInt64(deployment.Object, "spec", "replicas"); replicas != 0 {
		t.Fatalf("replicas = %d, want the stop to win with 0", replicas)
	}
}

// TestConvergePodShapes__AppliesTheDeclaredResources covers KOSD-TC-125 /
// KOSD-AC-62 across the pod shapes a package may render: a Pod, a CronJob's job
// template and a DaemonSet whose count the application never owns.
func TestConvergePodShapes__AppliesTheDeclaredResources(t *testing.T) {
	containers := []any{map[string]any{"name": "app"}}
	limitRange := func() map[string]any { return map[string]any{"containers": containers} }
	pod := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]any{"name": "web"},
		"spec":     limitRange(),
	}}
	cronJob := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch/v1", "kind": "CronJob",
		"metadata": map[string]any{"name": "web"},
		"spec": map[string]any{"jobTemplate": map[string]any{"spec": map[string]any{
			"template": map[string]any{"spec": limitRange()},
		}}},
	}}
	daemonSet := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1", "kind": "DaemonSet",
		"metadata": map[string]any{"name": "web"},
		"spec":     map[string]any{"template": map[string]any{"spec": limitRange()}},
	}}
	Converge([]*unstructured.Unstructured{pod, cronJob, daemonSet}, WorkloadTarget{
		Replicas:  new(int32(3)),
		Resources: &v1beta1.ResourceRequirements{Requests: v1beta1.ResourceList{CPU: "250m"}},
	})

	for name, path := range map[string][]string{
		"Pod":       {"spec", "containers"},
		"CronJob":   {"spec", "jobTemplate", "spec", "template", "spec", "containers"},
		"DaemonSet": {"spec", "template", "spec", "containers"},
	} {
		object := map[string]*unstructured.Unstructured{"Pod": pod, "CronJob": cronJob, "DaemonSet": daemonSet}[name]
		value, found, err := unstructured.NestedSlice(object.Object, path...)
		if err != nil || !found || len(value) != 1 {
			t.Fatalf("%s containers = %v (%v), want one", name, value, err)
		}
		container, _ := value[0].(map[string]any)
		resources, ok := container["resources"].(map[string]any)
		if !ok || len(resources) == 0 {
			t.Fatalf("%s container resources = %v, want the declared set", name, container["resources"])
		}
	}
	if _, found, _ := unstructured.NestedFieldNoCopy(daemonSet.Object, "spec", "replicas"); found {
		t.Fatal("a DaemonSet gained a replica count it does not own")
	}
}
