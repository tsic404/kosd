package app

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/state"
	"github.com/tsic404/kosd/pkg/write"
)

// flowStore is an in-memory Store that serves the objects a round reads and
// keeps what it writes, deletes and records.
type flowStore struct {
	objects       map[string]*unstructured.Unstructured
	listed        []unstructured.Unstructured
	applies       []*unstructured.Unstructured
	deleted       []write.Ref
	events        []string
	status        *v1beta1.ApplicationStatus
	applyFailure  func(*unstructured.Unstructured) error
	deleteFailure func(write.Ref) error
}

// Get serves one stored object.
func (s *flowStore) Get(_ context.Context, ref write.Ref) (*unstructured.Unstructured, error) {
	object, found := s.objects[roundKey(ref)]
	if !found {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: ref.Kind}, ref.Name)
	}
	return object.DeepCopy(), nil
}

// List serves the fixed list the case configured.
func (s *flowStore) List(context.Context, schema.GroupVersionResource, string, string) ([]unstructured.Unstructured, error) {
	return s.listed, nil
}

// Apply keeps the written object; the configured failure is the injected fault.
func (s *flowStore) Apply(_ context.Context, _ string, document *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	if s.applyFailure != nil {
		if err := s.applyFailure(document); err != nil {
			return nil, err
		}
	}
	s.applies = append(s.applies, document.DeepCopy())
	if s.objects == nil {
		s.objects = map[string]*unstructured.Unstructured{}
	}
	s.objects[roundKey(objectRefToRef(objectRefOf(document)))] = document.DeepCopy()
	return document, nil
}

// ApplyStatus keeps the status the round wrote.
func (s *flowStore) ApplyStatus(_ context.Context, document *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	application := &v1beta1.Application{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(document.Object, application); err != nil {
		return nil, err
	}
	status := application.Status
	s.status = &status
	return document, nil
}

// CreateRecord accepts the record a round creates.
func (s *flowStore) CreateRecord(context.Context, *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	return nil, nil
}

// Delete records the consumed or removed object.
func (s *flowStore) Delete(_ context.Context, _ string, ref write.Ref) error {
	if s.deleteFailure != nil {
		if err := s.deleteFailure(ref); err != nil {
			return err
		}
	}
	s.deleted = append(s.deleted, ref)
	if s.objects != nil {
		delete(s.objects, roundKey(ref))
	}
	return nil
}

// SetFinalizers accepts a finalizer write.
func (s *flowStore) SetFinalizers(_ context.Context, _ write.Ref, _ []string) (*unstructured.Unstructured, error) {
	return nil, nil
}

// RecordEvent keeps the event reason so a case can require it.
func (s *flowStore) RecordEvent(_ context.Context, _ *v1beta1.Application, _, reason, _ string, _ time.Time) error {
	s.events = append(s.events, reason)
	return nil
}

// objectRefToRef turns a status reference back into a store reference.
func objectRefToRef(ref v1beta1.ObjectRef) write.Ref {
	return write.Ref{Group: ref.Group, Version: ref.Version, Kind: ref.Kind, Namespace: ref.Namespace, Name: ref.Name}
}

// flowTemplate is a package whose data carries one config-driven field and one
// fixed field, so a drift case can produce both an expressible and an
// inexpressible difference (C-35).
const flowTemplate = `apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ .Name }}
  namespace: {{ .Namespace }}
data:
  mode: "{{ .Config.mode }}"
  fixed: "constant"
`

// flowFields is the config structure flowTemplate renders.
func flowFields() []v1beta1.ConfigField {
	return []v1beta1.ConfigField{{Name: "mode", Type: TypeString, Default: new("desired")}}
}

// flowDefinition builds a package of one version and data format, pinned to the
// digest of its own content.
func flowDefinition(t *testing.T, version, dataFormat string) *v1beta1.ApplicationDefinition {
	t.Helper()
	return definitionWithConfig(t, flowFields(), flowTemplate, func(spec *v1beta1.ApplicationDefinitionSpec) {
		spec.Package.Version = version
		spec.Package.DataFormat = dataFormat
	}, "web")
}

// flowApplication builds the one application these cases drive.
func flowApplication(t *testing.T, config map[string]any) *v1beta1.Application {
	t.Helper()
	raw, err := json.Marshal(config)
	if err != nil {
		t.Fatalf("encode the config: %v", err)
	}
	return &v1beta1.Application{
		ObjectMeta: metav1.ObjectMeta{
			Name: "web", Namespace: "default", UID: "uid-1", Generation: 3,
			Finalizers: []string{Finalizer},
		},
		Spec: v1beta1.ApplicationSpec{
			DefinitionRef: "web",
			Namespace:     "apps",
			Config:        runtime.RawExtension{Raw: raw},
		},
	}
}

// flowBaseline renders the baseline one package wrote.
func flowBaseline(t *testing.T, application *v1beta1.Application, definition *v1beta1.ApplicationDefinition, config map[string]any) *target {
	t.Helper()
	return targetFor(t, application, definition, config)
}

// storeDefinition puts one definition where the controller reads it.
func storeDefinition(t *testing.T, store *flowStore, definition *v1beta1.ApplicationDefinition) {
	t.Helper()
	object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(definition)
	if err != nil {
		t.Fatalf("encode the definition: %v", err)
	}
	if store.objects == nil {
		store.objects = map[string]*unstructured.Unstructured{}
	}
	store.objects[roundKey(write.Ref{Kind: "ApplicationDefinition", Name: definition.Name})] =
		&unstructured.Unstructured{Object: object}
}

// storeLive puts the objects one rendered set names where the controller reads
// the cluster's state.
func storeLive(t *testing.T, store *flowStore, objects []*unstructured.Unstructured) {
	t.Helper()
	if store.objects == nil {
		store.objects = map[string]*unstructured.Unstructured{}
	}
	for _, object := range objects {
		store.objects[roundKey(objectRefToRef(objectRefOf(object)))] = object.DeepCopy()
	}
}

// flowDrift is one external write on flowTemplate's config-driven field.
func flowDrift() []v1beta1.DriftEntry {
	return []v1beta1.DriftEntry{{
		Object:   v1beta1.ObjectRef{Version: "v1", Kind: "ConfigMap", Namespace: "apps", Name: "web"},
		Path:     "data.mode",
		External: `"external"`,
		Expected: `"desired"`,
	}}
}

// requireCondition requires one condition of the stored status.
func requireCondition(t *testing.T, status *v1beta1.ApplicationStatus, conditionType string) metav1.Condition {
	t.Helper()
	condition, found := state.Find(status.Conditions, conditionType)
	if !found {
		t.Fatalf("conditions = %v, want %s", status.Conditions, conditionType)
	}
	return condition
}

// TestUpgradePreflight__ReportsUpgradingBeforeWritingTheNewManifests covers
// UPDATER-TC-50 / UPDATER-AC-25: a spec write that names a new package reports
// the passed preflight on its own round and writes no downstream object yet.
func TestUpgradePreflight__ReportsUpgradingBeforeWritingTheNewManifests(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	old := flowDefinition(t, "1.0.0", "1")
	next := flowDefinition(t, "2.0.0", "1")
	application := flowApplication(t, map[string]any{"mode": "desired"})
	baseline := flowBaseline(t, application, old, map[string]any{"mode": "desired"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:      baseline.applied,
	}
	store := &flowStore{}
	controller := NewController(store, Options{Volumes: fixedVolumes{}})
	nextTarget := targetFor(t, application, next, map[string]any{"mode": "desired"})

	result, err := controller.upgrade(context.Background(), application, nextTarget, next,
		map[string]any{"mode": "desired"}, nil, CapabilityResult{}, now)
	if err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	if result.RequeueAfter != time.Second {
		t.Fatalf("requeue = %v, want the preflight round to be re-driven in %v", result.RequeueAfter, time.Second)
	}
	if len(store.applies) != 0 {
		t.Fatalf("the preflight round wrote %d objects, want none before the manifests are applied", len(store.applies))
	}
	if store.status == nil {
		t.Fatal("the preflight round wrote no status")
	}
	if store.status.Phase != PhaseUpgrading {
		t.Fatalf("phase = %q, want %q", store.status.Phase, PhaseUpgrading)
	}
	if store.status.Applied == nil || store.status.Applied.SpecDigest != baseline.applied.SpecDigest {
		t.Fatalf("applied = %+v, want the baseline the preflight did not replace", store.status.Applied)
	}
	if store.status.Upgrade == nil || store.status.Upgrade.Target != next.Spec.Package.Digest {
		t.Fatalf("status.upgrade = %+v, want the target %q", store.status.Upgrade, next.Spec.Package.Digest)
	}
	if store.status.Upgrade.RenderDigest != nextTarget.convergedDigest {
		t.Fatalf("render digest = %q, want the converged target %q", store.status.Upgrade.RenderDigest, nextTarget.convergedDigest)
	}
	condition := requireCondition(t, store.status, api.ConditionReconciled)
	if condition.Status != metav1.ConditionFalse || condition.Reason != PhaseUpgrading {
		t.Fatalf("Reconciled = %+v, want the preflight pass recorded as pending", condition)
	}
}

// TestUpgradePreflight__RefusesAnIrreversibleChangeAndKeepsTheBaseline covers
// UPDATER-TC-52 / UPDATER-AC-26: a data format change is refused before any
// write, the phase stays Ready and the stored baseline is untouched.
func TestUpgradePreflight__RefusesAnIrreversibleChangeAndKeepsTheBaseline(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	old := flowDefinition(t, "1.0.0", "1")
	next := flowDefinition(t, "2.0.0", "2")
	application := flowApplication(t, map[string]any{"mode": "desired"})
	baseline := flowBaseline(t, application, old, map[string]any{"mode": "desired"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:      baseline.applied,
	}
	store := &flowStore{}
	controller := NewController(store, Options{Volumes: fixedVolumes{}})
	nextTarget := targetFor(t, application, next, map[string]any{"mode": "desired"})

	if _, err := controller.upgrade(context.Background(), application, nextTarget, next,
		map[string]any{"mode": "desired"}, nil, CapabilityResult{}, now); err != nil {
		t.Fatalf("refused upgrade: %v", err)
	}
	if len(store.applies) != 0 {
		t.Fatalf("the refused upgrade wrote %d objects", len(store.applies))
	}
	if store.status == nil {
		t.Fatal("the refusal wrote no status")
	}
	if store.status.Phase != PhaseReady {
		t.Fatalf("phase = %q, want the pre-upgrade %q", store.status.Phase, PhaseReady)
	}
	if store.status.Applied == nil || store.status.Applied.SpecDigest != baseline.applied.SpecDigest ||
		store.status.Applied.DefinitionDigest != baseline.applied.DefinitionDigest {
		t.Fatalf("applied = %+v, want the unchanged baseline", store.status.Applied)
	}
	condition := requireCondition(t, store.status, ConditionIrreversibleUpgrade)
	if condition.Status != metav1.ConditionTrue || condition.Reason != ConditionIrreversibleUpgrade {
		t.Fatalf("IrreversibleUpgrade = %+v, want a True refusal", condition)
	}
	if !strings.Contains(condition.Message, v1beta1.IrreversibleDataFormat) {
		t.Fatalf("refusal message = %q, want it to name %q", condition.Message, v1beta1.IrreversibleDataFormat)
	}
	if store.status.Upgrade == nil || len(store.status.Upgrade.Irreversible) != 1 ||
		store.status.Upgrade.Irreversible[0].Kind != v1beta1.IrreversibleDataFormat {
		t.Fatalf("status.upgrade = %+v, want one data format item", store.status.Upgrade)
	}
}

// TestUpgradeApply__RecordsTheNewBaselineAndTheUpgradeEvent covers
// UPDATER-TC-50 / UPDATER-AC-25: the pending target is applied, the new
// manifests become the baseline and the event stream records the upgrade.
func TestUpgradeApply__RecordsTheNewBaselineAndTheUpgradeEvent(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	old := flowDefinition(t, "1.0.0", "1")
	next := flowDefinition(t, "2.0.0", "1")
	application := flowApplication(t, map[string]any{"mode": "new"})
	baseline := flowBaseline(t, application, old, map[string]any{"mode": "new"})
	nextTarget := targetFor(t, application, next, map[string]any{"mode": "new"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseUpgrading},
		Applied:      baseline.applied,
		Upgrade: &v1beta1.UpgradeStatus{
			Target:       nextTarget.applied.DefinitionDigest,
			SpecDigest:   nextTarget.applied.SpecDigest,
			RenderDigest: nextTarget.convergedDigest,
		},
		RetryCount: 2,
	}
	store := &flowStore{}
	controller := NewController(store, Options{Volumes: fixedVolumes{}})

	result, err := controller.upgrade(context.Background(), application, nextTarget, next,
		map[string]any{"mode": "new"}, nil, CapabilityResult{}, now)
	if err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	if result.RequeueAfter != readyResync {
		t.Fatalf("requeue = %v, want %v", result.RequeueAfter, readyResync)
	}
	if len(store.applies) != len(nextTarget.objects) {
		t.Fatalf("wrote %d objects, want the %d the target renders", len(store.applies), len(nextTarget.objects))
	}
	if store.status == nil {
		t.Fatal("the applied upgrade wrote no status")
	}
	if store.status.Phase != PhaseReady {
		t.Fatalf("phase = %q, want %q", store.status.Phase, PhaseReady)
	}
	if store.status.Applied == nil || store.status.Applied.DefinitionDigest != next.Spec.Package.Digest ||
		store.status.Applied.SpecDigest != nextTarget.applied.SpecDigest {
		t.Fatalf("applied = %+v, want the new baseline", store.status.Applied)
	}
	if store.status.Upgrade != nil {
		t.Fatalf("status.upgrade = %+v, want it cleared by the completed upgrade", store.status.Upgrade)
	}
	if store.status.RetryCount != 0 {
		t.Fatalf("retryCount = %d, want the budget reset by a completed upgrade", store.status.RetryCount)
	}
	if len(store.events) != 1 || store.events[0] != EventUpgradeCompleted {
		t.Fatalf("events = %v, want one %s", store.events, EventUpgradeCompleted)
	}
}

// TestUpgradeFailure__ReappliesThePreviousManifestsAndDropsTheFailedAddition
// covers UPDATER-TC-51 / UPDATER-AC-25 and KOSD-TC-116: a failed upgrade is
// reverted to the previous manifest set, the objects the attempt added are
// removed, the phase returns to Ready and the rollback is recorded.
func TestUpgradeFailure__ReappliesThePreviousManifestsAndDropsTheFailedAddition(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	old := flowDefinition(t, "1.0.0", "1")
	next := flowDefinition(t, "2.0.0", "1")
	application := flowApplication(t, map[string]any{"mode": "new"})
	baseline := flowBaseline(t, application, old, map[string]any{"mode": "old"})
	nextTarget := targetFor(t, application, next, map[string]any{"mode": "new"})
	added := v1beta1.ObjectRef{Version: "v1", Kind: "Secret", Namespace: "apps", Name: "added-by-the-attempt"}
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseUpgrading},
		Applied:      baseline.applied,
		Rendered:     append(refsOf(nextTarget.objects), added),
		Upgrade: &v1beta1.UpgradeStatus{
			Target:       nextTarget.applied.DefinitionDigest,
			SpecDigest:   nextTarget.applied.SpecDigest,
			RenderDigest: nextTarget.convergedDigest,
		},
	}
	store := &flowStore{applyFailure: func(object *unstructured.Unstructured) error {
		mode, _, _ := unstructured.NestedString(object.Object, "data", "mode")
		if mode == "new" {
			return errors.New("the upgrade could not write the new ConfigMap")
		}
		return nil
	}}
	controller := NewController(store, Options{Volumes: fixedVolumes{}})

	_, err := controller.upgrade(context.Background(), application, nextTarget, next,
		map[string]any{"mode": "new"}, nil, CapabilityResult{}, now)
	if err != nil {
		t.Fatalf("failed upgrade: %v", err)
	}
	if store.status == nil {
		t.Fatal("the rollback wrote no status")
	}
	if store.status.Phase != PhaseReady {
		t.Fatalf("phase = %q, want %q after the rollback", store.status.Phase, PhaseReady)
	}
	if store.status.Applied == nil || store.status.Applied.SpecDigest != baseline.applied.SpecDigest ||
		store.status.Applied.DefinitionDigest != baseline.applied.DefinitionDigest {
		t.Fatalf("applied = %+v, want the previous baseline", store.status.Applied)
	}
	if store.status.Upgrade == nil || !store.status.Upgrade.RolledBack {
		t.Fatalf("status.upgrade = %+v, want a reverted target", store.status.Upgrade)
	}
	condition := requireCondition(t, store.status, ConditionUpgradeFailed)
	if condition.Status != metav1.ConditionTrue || !strings.Contains(condition.Message, "could not write") {
		t.Fatalf("UpgradeFailed = %+v, want the write failure", condition)
	}
	if len(store.deleted) != 1 || store.deleted[0].Name != added.Name {
		t.Fatalf("deleted = %v, want the object the failed attempt added", store.deleted)
	}
	if len(store.applies) != 1 || store.applies[0].GetName() != "web" {
		t.Fatalf("applies = %v, want the previous manifest set re-applied", store.applies)
	}
	if len(store.events) != 1 || store.events[0] != EventUpgradeRolledBack {
		t.Fatalf("events = %v, want one %s", store.events, EventUpgradeRolledBack)
	}
}

// TestUpgradeWait__AnswersAnExternalWriteOnARolledBackTarget covers KOSD-TC-116
// / KOSD-AC-57: a target that was reverted is not attempted again, and a write
// made outside KOS while it waits is still answered by the drift policy.
func TestUpgradeWait__AnswersAnExternalWriteOnARolledBackTarget(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	old := flowDefinition(t, "1.0.0", "1")
	next := flowDefinition(t, "2.0.0", "1")
	application := flowApplication(t, map[string]any{"mode": "desired"})
	application.Spec.DriftPolicy = v1beta1.DriftPolicyAdopt
	baseline := flowBaseline(t, application, old, map[string]any{"mode": "desired"})
	nextTarget := targetFor(t, application, next, map[string]any{"mode": "desired"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:      baseline.applied,
		Upgrade: &v1beta1.UpgradeStatus{
			Target:       nextTarget.applied.DefinitionDigest,
			SpecDigest:   nextTarget.applied.SpecDigest,
			RenderDigest: nextTarget.convergedDigest,
			RolledBack:   true,
		},
	}
	store := &flowStore{}
	controller := NewController(store, Options{Volumes: fixedVolumes{}})

	if _, err := controller.upgrade(context.Background(), application, nextTarget, next,
		map[string]any{"mode": "desired"}, flowDrift(), CapabilityResult{}, now); err != nil {
		t.Fatalf("waiting upgrade: %v", err)
	}
	if len(store.applies) != 0 {
		t.Fatalf("the waiting round wrote %d objects, want no retry of the reverted target", len(store.applies))
	}
	if store.status == nil {
		t.Fatal("the waiting round wrote no status")
	}
	if store.status.Phase != PhaseReady {
		t.Fatalf("phase = %q, want %q while the target waits", store.status.Phase, PhaseReady)
	}
	condition := requireCondition(t, store.status, ConditionUpgradeFailed)
	if !strings.Contains(condition.Message, "rolled back") {
		t.Fatalf("UpgradeFailed = %+v, want the reverted-target refusal", condition)
	}
	if len(store.status.Drift) != 1 || store.status.Drift[0].Path != "data.mode" ||
		store.status.Drift[0].External != `"external"` {
		t.Fatalf("status.drift = %v, want the external write recorded", store.status.Drift)
	}
}

// TestDriftReconcilePolicy__WritesTheDesiredValueBack covers KOSD-TC-116 /
// KOSD-AC-57: the reconcile policy re-applies the desired manifests, so the
// external value is gone and no drift condition is left.
func TestDriftReconcilePolicy__WritesTheDesiredValueBack(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	definition := flowDefinition(t, "1.0.0", "1")
	application := flowApplication(t, map[string]any{"mode": "desired"})
	baseline := flowBaseline(t, application, definition, map[string]any{"mode": "desired"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:      baseline.applied,
		Rendered:     refsOf(baseline.objects),
	}
	store := &flowStore{}
	controller := NewController(store, Options{Volumes: fixedVolumes{}})

	if _, err := controller.reconcileApplied(context.Background(), application, definition,
		map[string]any{"mode": "desired"}, baseline.applied, flowDrift(), CapabilityResult{}, now); err != nil {
		t.Fatalf("reconcile drift: %v", err)
	}
	if len(store.applies) != 1 {
		t.Fatalf("applied %d objects, want the desired manifest written back", len(store.applies))
	}
	mode, _, _ := unstructured.NestedString(store.applies[0].Object, "data", "mode")
	if mode != "desired" {
		t.Fatalf("downstream mode = %q, want the desired %q", mode, "desired")
	}
	if store.status == nil {
		t.Fatal("the reconcile round wrote no status")
	}
	if len(store.status.Drift) != 0 {
		t.Fatalf("status.drift = %v, want no record after the write-back", store.status.Drift)
	}
	if _, found := state.Find(store.status.Conditions, ConditionDrifted); found {
		t.Fatalf("conditions = %v, want no drift report after the write-back", store.status.Conditions)
	}
	if store.status.Applied == nil || store.status.Applied.SpecDigest != baseline.applied.SpecDigest {
		t.Fatalf("applied = %+v, want the baseline kept", store.status.Applied)
	}
}

// TestDriftAdoptPolicy__RecordsTheExternalValueAndLeavesTheObjectAlone covers
// KOSD-TC-116 / KOSD-AC-57: adopt records the value the config structure can
// express and does not write the desired value over the user's object.
func TestDriftAdoptPolicy__RecordsTheExternalValueAndLeavesTheObjectAlone(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	definition := flowDefinition(t, "1.0.0", "1")
	application := flowApplication(t, map[string]any{"mode": "desired"})
	application.Spec.DriftPolicy = v1beta1.DriftPolicyAdopt
	baseline := flowBaseline(t, application, definition, map[string]any{"mode": "desired"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:      baseline.applied,
		Rendered:     refsOf(baseline.objects),
	}
	store := &flowStore{}
	controller := NewController(store, Options{Volumes: fixedVolumes{}})

	if _, err := controller.reconcileApplied(context.Background(), application, definition,
		map[string]any{"mode": "desired"}, baseline.applied, flowDrift(), CapabilityResult{}, now); err != nil {
		t.Fatalf("adopt drift: %v", err)
	}
	if len(store.applies) != 0 {
		t.Fatalf("applied %d objects under adopt, want the user's value left in place", len(store.applies))
	}
	if store.status == nil {
		t.Fatal("the adopt round wrote no status")
	}
	if len(store.status.Drift) != 1 || store.status.Drift[0].Path != "data.mode" ||
		store.status.Drift[0].External != `"external"` || store.status.Drift[0].Expected != `"desired"` {
		t.Fatalf("status.drift = %v, want the recorded external value", store.status.Drift)
	}
	condition := requireCondition(t, store.status, ConditionDrifted)
	if condition.Status != metav1.ConditionTrue || !strings.Contains(condition.Message, "written outside KOS") {
		t.Fatalf("Drifted = %+v, want the external values reported", condition)
	}
	if store.status.Health.State != v1beta1.HealthStateDegraded {
		t.Fatalf("health = %q, want %q while an external value stays", store.status.Health.State, v1beta1.HealthStateDegraded)
	}
}

// TestDriftAdoptPolicy__RefusesToRecordAValueTheConfigCannotExpress covers
// KOSD-TC-116 / KOSD-AC-57: an inexpressible difference gets no status.drift
// record and the drift condition stays so the value cannot be acted on.
func TestDriftAdoptPolicy__RefusesToRecordAValueTheConfigCannotExpress(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	definition := flowDefinition(t, "1.0.0", "1")
	application := flowApplication(t, map[string]any{"mode": "desired"})
	application.Spec.DriftPolicy = v1beta1.DriftPolicyAdopt
	baseline := flowBaseline(t, application, definition, map[string]any{"mode": "desired"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:      baseline.applied,
		Rendered:     refsOf(baseline.objects),
	}
	drift := []v1beta1.DriftEntry{{
		Object:   v1beta1.ObjectRef{Version: "v1", Kind: "ConfigMap", Namespace: "apps", Name: "web"},
		Path:     "data.fixed",
		External: `"edited"`,
		Expected: `"constant"`,
	}}
	store := &flowStore{}
	controller := NewController(store, Options{Volumes: fixedVolumes{}})

	if _, err := controller.reconcileApplied(context.Background(), application, definition,
		map[string]any{"mode": "desired"}, baseline.applied, drift, CapabilityResult{}, now); err != nil {
		t.Fatalf("adopt drift: %v", err)
	}
	if store.status == nil {
		t.Fatal("the adopt round wrote no status")
	}
	if len(store.status.Drift) != 0 {
		t.Fatalf("status.drift = %v, want no record for an inexpressible value", store.status.Drift)
	}
	condition := requireCondition(t, store.status, ConditionDrifted)
	if !strings.Contains(condition.Message, "written outside KOS") {
		t.Fatalf("Drifted = %+v, want the inexpressible difference named", condition)
	}
}

// TestDriftIgnorePolicy__LeavesTheExternalValueAndOnlyReportsIt covers
// KOSD-TC-116 / KOSD-AC-57: ignore never writes the desired value back, keeps
// no record and reports the external value.
func TestDriftIgnorePolicy__LeavesTheExternalValueAndOnlyReportsIt(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	definition := flowDefinition(t, "1.0.0", "1")
	application := flowApplication(t, map[string]any{"mode": "desired"})
	application.Spec.DriftPolicy = v1beta1.DriftPolicyIgnore
	baseline := flowBaseline(t, application, definition, map[string]any{"mode": "desired"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:      baseline.applied,
		Rendered:     refsOf(baseline.objects),
	}
	store := &flowStore{}
	controller := NewController(store, Options{Volumes: fixedVolumes{}})

	if _, err := controller.reconcileApplied(context.Background(), application, definition,
		map[string]any{"mode": "desired"}, baseline.applied, flowDrift(), CapabilityResult{}, now); err != nil {
		t.Fatalf("ignore drift: %v", err)
	}
	if len(store.applies) != 0 {
		t.Fatalf("applied %d objects under ignore, want the external value left in place", len(store.applies))
	}
	if store.status == nil {
		t.Fatal("the ignore round wrote no status")
	}
	if len(store.status.Drift) != 0 {
		t.Fatalf("status.drift = %v, want only a report under ignore", store.status.Drift)
	}
	condition := requireCondition(t, store.status, ConditionDrifted)
	if !strings.Contains(condition.Message, "written outside KOS") {
		t.Fatalf("Drifted = %+v, want the external value reported as left in place", condition)
	}
}

// TestSuspend__HoldsTheWriteBackForConfirmation covers UPDATER-TC-53 /
// UPDATER-AC-26: an external change on an application whose upgrade is
// irreversible suspends reconciliation, and the reconcile policy waits for the
// confirmation instead of writing the old version back.
func TestSuspend__HoldsTheWriteBackForConfirmation(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	old := flowDefinition(t, "1.0.0", "1")
	next := flowDefinition(t, "2.0.0", "2")
	application := flowApplication(t, map[string]any{"mode": "desired"})
	baseline := flowBaseline(t, application, old, map[string]any{"mode": "desired"})
	nextTarget := targetFor(t, application, next, map[string]any{"mode": "desired"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:      baseline.applied,
	}
	store := &flowStore{}
	controller := NewController(store, Options{Volumes: fixedVolumes{}})

	result, err := controller.suspend(context.Background(), application, nextTarget, next,
		map[string]any{"mode": "desired"}, flowDrift(), now)
	if err != nil {
		t.Fatalf("suspend: %v", err)
	}
	if result.RequeueAfter != pendingResync {
		t.Fatalf("requeue = %v, want %v", result.RequeueAfter, pendingResync)
	}
	if len(store.applies) != 0 {
		t.Fatalf("the paused round wrote %d objects, want none", len(store.applies))
	}
	if store.status == nil {
		t.Fatal("the pause wrote no status")
	}
	if store.status.Phase != PhaseReady {
		t.Fatalf("phase = %q, want %q while the pause waits", store.status.Phase, PhaseReady)
	}
	if store.status.Health.State != v1beta1.HealthStateDegraded {
		t.Fatalf("health = %q, want %q while the pause waits", store.status.Health.State, v1beta1.HealthStateDegraded)
	}
	condition := requireCondition(t, store.status, api.ConditionReconciled)
	if condition.Status != metav1.ConditionFalse || condition.Reason != ReasonExternalChangePending {
		t.Fatalf("Reconciled = %+v, want the external-change pause", condition)
	}
	drifted := requireCondition(t, store.status, ConditionDrifted)
	if !strings.Contains(drifted.Message, "waits for the confirmation") {
		t.Fatalf("Drifted = %+v, want the waiting reconcile policy", drifted)
	}
	if len(store.status.Drift) != 0 {
		t.Fatalf("status.drift = %v, want no record while the write-back waits", store.status.Drift)
	}
	if store.status.Upgrade == nil || len(store.status.Upgrade.Irreversible) != 1 {
		t.Fatalf("status.upgrade = %+v, want the irreversible preflight report", store.status.Upgrade)
	}
}

// TestSuspendAdopt__RecordsTheExternalValueWhileTheTargetWaits covers
// UPDATER-TC-53 / UPDATER-AC-26 and KOSD-TC-116: the adopt policy records what
// it can express even while the irreversible upgrade waits for confirmation.
func TestSuspendAdopt__RecordsTheExternalValueWhileTheTargetWaits(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	old := flowDefinition(t, "1.0.0", "1")
	next := flowDefinition(t, "2.0.0", "2")
	application := flowApplication(t, map[string]any{"mode": "desired"})
	application.Spec.DriftPolicy = v1beta1.DriftPolicyAdopt
	baseline := flowBaseline(t, application, old, map[string]any{"mode": "desired"})
	nextTarget := targetFor(t, application, next, map[string]any{"mode": "desired"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:      baseline.applied,
	}
	store := &flowStore{}
	controller := NewController(store, Options{Volumes: fixedVolumes{}})

	if _, err := controller.suspend(context.Background(), application, nextTarget, next,
		map[string]any{"mode": "desired"}, flowDrift(), now); err != nil {
		t.Fatalf("suspend: %v", err)
	}
	if len(store.applies) != 0 {
		t.Fatalf("the paused round wrote %d objects, want none", len(store.applies))
	}
	if store.status == nil {
		t.Fatal("the pause wrote no status")
	}
	if len(store.status.Drift) != 1 || store.status.Drift[0].Path != "data.mode" {
		t.Fatalf("status.drift = %v, want the external value recorded under adopt", store.status.Drift)
	}
	condition := requireCondition(t, store.status, api.ConditionReconciled)
	if condition.Reason != ReasonExternalChangePending {
		t.Fatalf("Reconciled = %+v, want the external-change pause", condition)
	}
}

// confirmRecord is the one-shot record a confirmation submits.
func confirmRecord(applicationUID, target, stored string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      ConfirmRecordName(applicationUID, target),
			"namespace": api.SystemNamespace,
		},
		"data": map[string]any{
			ActionTargetDigestKey: target,
			ActionSpecDigestKey:   stored,
		},
	}}
}

// TestConfirm__AgreesOnTargetSpecAndObservedState covers UPDATER-TC-53 /
// UPDATER-AC-26: the record, the spec and the downstream state agree, so the
// external change becomes the new baseline, the record is consumed and the
// confirmation is recorded.
func TestConfirm__AgreesOnTargetSpecAndObservedState(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	old := flowDefinition(t, "1.0.0", "1")
	next := flowDefinition(t, "2.0.0", "2")
	application := flowApplication(t, map[string]any{"mode": "desired"})
	baseline := flowBaseline(t, application, old, map[string]any{"mode": "desired"})
	nextTarget := targetFor(t, application, next, map[string]any{"mode": "desired"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{
			Phase:      PhaseReady,
			Conditions: []metav1.Condition{state.Blocked(application.Generation, ReasonExternalChangePending, "external changes await confirmation")},
		},
		Applied: baseline.applied,
	}
	store := &flowStore{}
	storeDefinition(t, store, next)
	storeLive(t, store, nextTarget.objects)
	controller := NewController(store, Options{Volumes: fixedVolumes{}})
	record := confirmRecord(string(application.UID), nextTarget.convergedDigest, nextTarget.applied.SpecDigest)

	result, err := controller.confirm(context.Background(), application, record, now)
	if err != nil {
		t.Fatalf("confirm: %v", err)
	}
	if result.RequeueAfter != readyResync {
		t.Fatalf("requeue = %v, want %v", result.RequeueAfter, readyResync)
	}
	if store.status == nil {
		t.Fatal("the confirmation wrote no status")
	}
	if store.status.Applied == nil || store.status.Applied.DefinitionDigest != nextTarget.applied.DefinitionDigest ||
		store.status.Applied.SpecDigest != nextTarget.applied.SpecDigest {
		t.Fatalf("applied = %+v, want the confirmed target as the baseline", store.status.Applied)
	}
	if store.status.Upgrade != nil || len(store.status.Drift) != 0 {
		t.Fatalf("status = %+v, want the pause facts cleared", store.status)
	}
	condition := requireCondition(t, store.status, api.ConditionReconciled)
	if condition.Status != metav1.ConditionTrue {
		t.Fatalf("Reconciled = %+v, want the confirmed baseline applied", condition)
	}
	if _, found := state.Find(store.status.Conditions, ConditionIrreversibleUpgrade); found {
		t.Fatalf("conditions = %v, want the pause failure cleared", store.status.Conditions)
	}
	if len(store.events) != 1 || store.events[0] != EventExternalChangeConfirmed {
		t.Fatalf("events = %v, want one %s", store.events, EventExternalChangeConfirmed)
	}
	if len(store.deleted) != 1 || store.deleted[0].Name != ConfirmRecordName(string(application.UID), nextTarget.convergedDigest) {
		t.Fatalf("deleted = %v, want the consumed confirmation record", store.deleted)
	}
}

// TestConfirm__KeepsThePauseWhenTheSpecChangedAfterTheRecord covers
// UPDATER-TC-53 / UPDATER-AC-26: a record written against another spec cannot
// stand in for the requested upgrade, so the pause stays and the record is
// consumed without effect.
func TestConfirm__KeepsThePauseWhenTheSpecChangedAfterTheRecord(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	old := flowDefinition(t, "1.0.0", "1")
	next := flowDefinition(t, "2.0.0", "2")
	application := flowApplication(t, map[string]any{"mode": "desired"})
	baseline := flowBaseline(t, application, old, map[string]any{"mode": "desired"})
	nextTarget := targetFor(t, application, next, map[string]any{"mode": "desired"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{
			Phase:      PhaseReady,
			Conditions: []metav1.Condition{state.Blocked(application.Generation, ReasonExternalChangePending, "external changes await confirmation")},
		},
		Applied: baseline.applied,
	}
	store := &flowStore{}
	storeDefinition(t, store, next)
	storeLive(t, store, nextTarget.objects)
	controller := NewController(store, Options{Volumes: fixedVolumes{}})
	record := confirmRecord(string(application.UID), nextTarget.convergedDigest, "sha256:stale")

	if _, err := controller.confirm(context.Background(), application, record, now); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	if store.status == nil {
		t.Fatal("the refused confirmation wrote no status")
	}
	if store.status.Applied == nil || store.status.Applied.SpecDigest != baseline.applied.SpecDigest {
		t.Fatalf("applied = %+v, want the baseline kept while the spec differs", store.status.Applied)
	}
	condition := requireCondition(t, store.status, api.ConditionReconciled)
	if condition.Status != metav1.ConditionFalse || condition.Reason != ReasonExternalChangePending {
		t.Fatalf("Reconciled = %+v, want the pause kept", condition)
	}
	if !strings.Contains(condition.Message, "the spec changed after the confirmation was written") {
		t.Fatalf("pause message = %q, want the stale spec named", condition.Message)
	}
	if len(store.events) != 0 {
		t.Fatalf("events = %v, want the refused record to change nothing", store.events)
	}
	if len(store.deleted) != 1 {
		t.Fatalf("deleted = %v, want the ineffective record consumed", store.deleted)
	}
}

// TestConfirm__ConsumesTheRecordOutsideAPause covers UPDATER-TC-53: a
// confirmation resumes a pause, so outside one it has nothing to accept and is
// consumed so a later round runs the normal path.
func TestConfirm__ConsumesTheRecordOutsideAPause(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	application := flowApplication(t, map[string]any{"mode": "desired"})
	application.Status = v1beta1.ApplicationStatus{ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady}}
	store := &flowStore{}
	controller := NewController(store, Options{Volumes: fixedVolumes{}})
	record := confirmRecord(string(application.UID), "sha256:anywhere", "sha256:anywhere")

	result, err := controller.confirm(context.Background(), application, record, now)
	if err != nil {
		t.Fatalf("confirm outside a pause: %v", err)
	}
	if result.RequeueAfter != readyResync {
		t.Fatalf("requeue = %v, want %v", result.RequeueAfter, readyResync)
	}
	if store.status != nil {
		t.Fatalf("status = %+v, want no status write outside a pause", store.status)
	}
	if len(store.events) != 0 {
		t.Fatalf("events = %v, want nothing recorded", store.events)
	}
	if len(store.deleted) != 1 || store.deleted[0].Name != record.GetName() {
		t.Fatalf("deleted = %v, want the ineffective record consumed", store.deleted)
	}
}

// TestSteadyReinstall__RerendersTheStoredSpecAndClearsTheRetryBudget covers
// KOSD-TC-56 / KOSD-AC-27 with UPDATER-AC-25: a reinstall that keeps the spec
// re-renders the stored baseline, records it and resets the budget rather than
// running the upgrade preflight.
func TestSteadyReinstall__RerendersTheStoredSpecAndClearsTheRetryBudget(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	definition := flowDefinition(t, "1.0.0", "1")
	application := flowApplication(t, map[string]any{"mode": "desired"})
	baseline := flowBaseline(t, application, definition, map[string]any{"mode": "desired"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
		RetryCount:   3,
		Applied:      baseline.applied,
	}
	store := &flowStore{}
	storeDefinition(t, store, definition)
	storeLive(t, store, baseline.objects)
	controller := NewController(store, Options{Volumes: fixedVolumes{}})

	result, err := controller.steady(context.Background(), application, definition,
		map[string]any{"mode": "desired"}, CapabilityResult{}, now, true)
	if err != nil {
		t.Fatalf("reinstall round: %v", err)
	}
	if result.RequeueAfter != readyResync {
		t.Fatalf("requeue = %v, want %v", result.RequeueAfter, readyResync)
	}
	if store.status == nil {
		t.Fatal("the reinstall round wrote no status")
	}
	if store.status.Applied == nil || store.status.Applied.SpecDigest != baseline.applied.SpecDigest {
		t.Fatalf("applied = %+v, want the re-rendered baseline", store.status.Applied)
	}
	if store.status.RetryCount != 0 {
		t.Fatalf("retryCount = %d, want the budget reset by the completed reinstall", store.status.RetryCount)
	}
	if store.status.Phase != PhaseReady {
		t.Fatalf("phase = %q, want %q", store.status.Phase, PhaseReady)
	}
	if len(store.applies) != len(baseline.objects) {
		t.Fatalf("wrote %d objects, want the %d the stored spec renders", len(store.applies), len(baseline.objects))
	}
}
