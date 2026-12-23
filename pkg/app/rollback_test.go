package app

import (
	"context"
	"errors"
	"sort"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/change"
	"github.com/tsic404/kosd/pkg/state"
	"github.com/tsic404/kosd/pkg/write"
)

// errInjectedFailure is the fault the rollback cases inject through the store.
var errInjectedFailure = errors.New("injected write failure")

// recordedChanges keeps the instance change records a round writes (C-123).
type recordedChanges struct{ records []change.Record }

// Record implements change.Recorder.
func (r *recordedChanges) Record(_ context.Context, record change.Record) {
	r.records = append(r.records, record)
}

// rolledBackInstance builds one instance whose effective version replaced a
// previous successful one: the two baselines a user rollback moves between
// (C-120).
func rolledBackInstance(t *testing.T, previousConfig, currentConfig map[string]any) (*v1beta1.Application, *v1beta1.ApplicationDefinition, *target, *target) {
	t.Helper()
	old := flowDefinition(t, "1.0.0", "1")
	next := flowDefinition(t, "2.0.0", "1")
	application := flowApplication(t, currentConfig)
	previous := flowBaseline(t, application, old, previousConfig)
	current := flowBaseline(t, application, next, currentConfig)
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus:    v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:         current.applied,
		PreviousApplied: previous.applied,
	}
	return application, next, previous, current
}

// TestRollbackPreflight__RefusesAnInstanceWithoutAPreviousVersion covers
// KOSD-AC-100 / KOSD-TC-220: an instance that never replaced a successful
// baseline has nothing to return to, so the request is refused before any
// object or volume is touched.
func TestRollbackPreflight__RefusesAnInstanceWithoutAPreviousVersion(t *testing.T) {
	application, definition, _, current := rolledBackInstance(t,
		map[string]any{"mode": "old"}, map[string]any{"mode": "new"})
	application.Status.PreviousApplied = nil

	plan, refusal, err := PlanRollback(application, definition)
	if err != nil {
		t.Fatalf("plan rollback: %v", err)
	}
	if refusal == nil || refusal.Code != RollbackRefusedNoTarget {
		t.Fatalf("refusal = %+v, want %q", refusal, RollbackRefusedNoTarget)
	}
	if len(plan.RenderChanges) != 0 || len(plan.ConfigChanges) != 0 {
		t.Fatalf("the refused plan reports changes: %+v", plan)
	}
	if application.Status.Applied.RenderDigest != current.applied.RenderDigest {
		t.Fatal("the refusal changed the effective baseline")
	}
}

// TestRollbackPreflight__RefusesAVersionThatMoved covers KOSD-TC-220: an
// upgrade in flight is a concurrent change, so the rollback is refused instead
// of racing it.
func TestRollbackPreflight__RefusesAVersionThatMoved(t *testing.T) {
	application, definition, _, _ := rolledBackInstance(t,
		map[string]any{"mode": "old"}, map[string]any{"mode": "new"})
	application.Status.Phase = PhaseUpgrading

	_, refusal, err := PlanRollback(application, definition)
	if err != nil {
		t.Fatalf("plan rollback: %v", err)
	}
	if refusal == nil || refusal.Code != RollbackRefusedConcurrent {
		t.Fatalf("refusal = %+v, want %q", refusal, RollbackRefusedConcurrent)
	}
}

// TestRollbackPreflight__RefusesAnIrreversibleDataFormat covers KOSD-TC-220: a
// rollback that would cross a data format change is refused like the upgrade
// that would cross it the other way (C-34).
func TestRollbackPreflight__RefusesAnIrreversibleDataFormat(t *testing.T) {
	old := flowDefinition(t, "1.0.0", "1")
	next := flowDefinition(t, "2.0.0", "2")
	application := flowApplication(t, map[string]any{"mode": "new"})
	previous := flowBaseline(t, application, old, map[string]any{"mode": "old"})
	current := flowBaseline(t, application, next, map[string]any{"mode": "new"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus:    v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:         current.applied,
		PreviousApplied: previous.applied,
	}

	plan, refusal, err := PlanRollback(application, next)
	if err != nil {
		t.Fatalf("plan rollback: %v", err)
	}
	if refusal == nil || refusal.Code != RollbackRefusedIrreversible {
		t.Fatalf("refusal = %+v, want %q", refusal, RollbackRefusedIrreversible)
	}
	if len(plan.Irreversible) != 1 || plan.Irreversible[0].Kind != v1beta1.IrreversibleDataFormat {
		t.Fatalf("irreversible = %+v, want one data format item", plan.Irreversible)
	}
}

// TestRollbackPreflight__ReportsTheTargetAndTheDifference covers KOSD-AC-100:
// the preflight binds the previous package digest and manifest set, reports the
// manifest and config difference, and states that data is not restored.
func TestRollbackPreflight__ReportsTheTargetAndTheDifference(t *testing.T) {
	application, definition, previous, current := rolledBackInstance(t,
		map[string]any{"mode": "old"}, map[string]any{"mode": "new"})

	plan, refusal, err := PlanRollback(application, definition)
	if err != nil {
		t.Fatalf("plan rollback: %v", err)
	}
	if refusal != nil {
		t.Fatalf("refusal = %+v, want a confirmable plan", refusal)
	}
	if plan.Target.DefinitionDigest != previous.applied.DefinitionDigest {
		t.Fatalf("target package = %q, want %q", plan.Target.DefinitionDigest, previous.applied.DefinitionDigest)
	}
	if plan.Target.RenderDigest != previous.applied.RenderDigest {
		t.Fatalf("target render = %q, want %q", plan.Target.RenderDigest, previous.applied.RenderDigest)
	}
	if plan.Baseline != current.applied.RenderDigest {
		t.Fatalf("baseline = %q, want the effective render %q", plan.Baseline, current.applied.RenderDigest)
	}
	if plan.Target.Manifests != len(previous.applied.Render) {
		t.Fatalf("manifest count = %d, want %d", plan.Target.Manifests, len(previous.applied.Render))
	}
	if len(plan.ConfigChanges) != 1 || plan.ConfigChanges[0].Field != "mode" {
		t.Fatalf("config changes = %+v, want the mode field", plan.ConfigChanges)
	}
	if plan.ConfigChanges[0].To != `"old"` {
		t.Fatalf("config target value = %q, want the previous value", plan.ConfigChanges[0].To)
	}
	if len(plan.RenderChanges) == 0 {
		t.Fatal("the plan reports no manifest difference")
	}
	codes := map[string]bool{}
	for _, warning := range plan.Warnings {
		codes[warning.Code] = true
	}
	if !codes[RollbackWarningDataKept] {
		t.Fatalf("warnings = %+v, want %q", plan.Warnings, RollbackWarningDataKept)
	}
}

// TestRollbackPreflight__RedactsASensitiveValue covers KOSD-TC-220: the
// preflight of a rollback never reads a sensitive config value back; the field
// name stays, the values do not.
func TestRollbackPreflight__RedactsASensitiveValue(t *testing.T) {
	old := definitionWithConfig(t, []v1beta1.ConfigField{
		{Name: "mode", Type: TypeString, Sensitive: true, Default: new("old")},
	}, flowTemplate, func(spec *v1beta1.ApplicationDefinitionSpec) {
		spec.Package.Version = "1.0.0"
		spec.Package.DataFormat = "1"
	}, "web")
	next := definitionWithConfig(t, []v1beta1.ConfigField{
		{Name: "mode", Type: TypeString, Sensitive: true, Default: new("new")},
	}, flowTemplate, func(spec *v1beta1.ApplicationDefinitionSpec) {
		spec.Package.Version = "2.0.0"
		spec.Package.DataFormat = "1"
	}, "web")
	application := flowApplication(t, map[string]any{"mode": "new"})
	previous := flowBaseline(t, application, old, map[string]any{"mode": "old"})
	current := flowBaseline(t, application, next, map[string]any{"mode": "new"})
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus:    v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:         current.applied,
		PreviousApplied: previous.applied,
	}

	plan, refusal, err := PlanRollback(application, next)
	if err != nil || refusal != nil {
		t.Fatalf("plan rollback = %+v, %+v, %v", plan, refusal, err)
	}
	if len(plan.ConfigChanges) != 1 {
		t.Fatalf("config changes = %+v, want the sensitive field", plan.ConfigChanges)
	}
	if plan.ConfigChanges[0].From != "" || plan.ConfigChanges[0].To != "" {
		t.Fatalf("sensitive values were read back: %+v", plan.ConfigChanges[0])
	}
	redacted := false
	for _, warning := range plan.Warnings {
		redacted = redacted || warning.Code == RollbackWarningRedacted
	}
	if !redacted {
		t.Fatalf("warnings = %+v, want %q", plan.Warnings, RollbackWarningRedacted)
	}
}

// rollbackRecord builds the one-shot record one rollback request writes.
func rollbackRecord(target, baseline string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      ActionRecordName("uid-1", ActionRollback),
			"namespace": api.SystemNamespace,
			"uid":       "request-1",
		},
		"data": map[string]any{
			ActionDataKey:             "default/web",
			ActionTargetDigestKey:     target,
			ActionRollbackBaselineKey: baseline,
		},
	}}
}

// TestUserRollback__RestoresThePreviousBaseline covers KOSD-AC-100 /
// KOSD-TC-219: the accepted request moves the phase to Upgrading, the previous
// manifest set becomes the effective baseline, the replaced version becomes the
// rollback target, and the objects the new version added are removed.
func TestUserRollback__RestoresThePreviousBaseline(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	application, _, previous, current := rolledBackInstance(t,
		map[string]any{"mode": "old"}, map[string]any{"mode": "new"})
	extra := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "added-by-the-new-version", "namespace": "apps"},
		"data":     map[string]any{"mode": "new"},
	}}
	extraManifests, err := encodeManifests([]*unstructured.Unstructured{extra})
	if err != nil {
		t.Fatalf("encode the extra manifest: %v", err)
	}
	application.Status.Applied.Render = append(application.Status.Applied.Render, extraManifests...)

	store := &flowStore{}
	changes := &recordedChanges{}
	controller := NewController(store, Options{Volumes: fixedVolumes{}, Changes: changes})

	if _, err := controller.acceptRollback(context.Background(), application, rollbackRecord(previous.applied.RenderDigest, current.applied.RenderDigest), now); err != nil {
		t.Fatalf("accept rollback: %v", err)
	}
	if store.status == nil || store.status.Phase != PhaseUpgrading {
		t.Fatalf("accepted status = %+v, want %q", store.status, PhaseUpgrading)
	}
	if store.status.Rollback == nil || store.status.Rollback.RenderDigest != previous.applied.RenderDigest {
		t.Fatalf("rollback = %+v, want the previous render digest", store.status.Rollback)
	}
	if len(store.applies) != 0 {
		t.Fatalf("the accepted round wrote %d objects, want none before the apply", len(store.applies))
	}

	application.Status = *store.status
	store.deleted = nil
	if _, err := controller.performRollback(context.Background(), application, now.Add(time.Second)); err != nil {
		t.Fatalf("perform rollback: %v", err)
	}
	status := store.status
	if status == nil || status.Phase != PhaseReady {
		t.Fatalf("status = %+v, want %q", status, PhaseReady)
	}
	if status.Applied == nil || status.Applied.DefinitionDigest != previous.applied.DefinitionDigest {
		t.Fatalf("applied = %+v, want the previous package %q", status.Applied, previous.applied.DefinitionDigest)
	}
	if status.PreviousApplied == nil || status.PreviousApplied.DefinitionDigest != current.applied.DefinitionDigest {
		t.Fatalf("previousApplied = %+v, want the replaced package %q", status.PreviousApplied, current.applied.DefinitionDigest)
	}
	if status.Rollback == nil || status.Rollback.CompletedAt == nil || status.Rollback.Failed != "" {
		t.Fatalf("rollback = %+v, want a completed rollback", status.Rollback)
	}
	if status.Upgrade != nil {
		t.Fatalf("upgrade = %+v, want the automatic-rollback marker cleared", status.Upgrade)
	}
	found := false
	for _, ref := range store.deleted {
		found = found || ref.Name == "added-by-the-new-version"
	}
	if !found {
		t.Fatalf("deleted = %+v, want the object the new version added", store.deleted)
	}
	states := map[string]change.State{}
	for _, record := range changes.records {
		if record.Kind != change.KindUserRollback {
			continue
		}
		states[string(record.State)] = record.State
	}
	if states[string(change.StateAccepted)] != change.StateAccepted || states[string(change.StateReady)] != change.StateReady {
		t.Fatalf("change records = %+v, want an accepted and a ready user rollback", changes.records)
	}
}

// TestUserRollback__RestoresTheEffectiveVersionWhenTheTargetFails covers
// KOSD-TC-220: a rollback that cannot write its target restores the version the
// user had, keeps the reason and does not report a performed rollback.
func TestUserRollback__RestoresTheEffectiveVersionWhenTheTargetFails(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	application, _, previous, current := rolledBackInstance(t,
		map[string]any{"mode": "old"}, map[string]any{"mode": "new"})
	store := &flowStore{
		applyFailure: func(document *unstructured.Unstructured) error {
			if value, _, _ := unstructured.NestedString(document.Object, "data", "mode"); value == "old" {
				return errInjectedFailure
			}
			return nil
		},
	}
	changes := &recordedChanges{}
	controller := NewController(store, Options{Volumes: fixedVolumes{}, Changes: changes})
	if _, err := controller.acceptRollback(context.Background(), application, rollbackRecord(previous.applied.RenderDigest, current.applied.RenderDigest), now); err != nil {
		t.Fatalf("accept rollback: %v", err)
	}
	application.Status = *store.status
	store.applies = nil
	if _, err := controller.performRollback(context.Background(), application, now.Add(time.Second)); err != nil {
		t.Fatalf("perform rollback: %v", err)
	}
	status := store.status
	if status == nil || status.Phase != PhaseReady {
		t.Fatalf("status = %+v, want the effective version kept at %q", status, PhaseReady)
	}
	if status.Applied == nil || status.Applied.DefinitionDigest != current.applied.DefinitionDigest {
		t.Fatalf("applied = %+v, want the version the user had", status.Applied)
	}
	if status.Rollback == nil || status.Rollback.Failed == "" || status.Rollback.CompletedAt != nil {
		t.Fatalf("rollback = %+v, want the failure and no completion", status.Rollback)
	}
	if status.PreviousApplied == nil || status.PreviousApplied.DefinitionDigest != previous.applied.DefinitionDigest {
		t.Fatalf("previousApplied = %+v, want the target that was not reached", status.PreviousApplied)
	}
	condition, found := state.Find(status.Conditions, ConditionRollbackFailed)
	if !found || condition.Status != metav1.ConditionTrue {
		t.Fatalf("conditions = %+v, want a True %q", status.Conditions, ConditionRollbackFailed)
	}
	if len(store.applies) != 1 || !strings.Contains(store.applies[0].GetName(), "web") {
		t.Fatalf("applies = %d, want the restore of the effective version", len(store.applies))
	}
}

// TestUserRollback__KeepsTheFailureWhenTheRestoreFailsToo covers KOSD-TC-220:
// when the target and the restore both fail, the instance ends in Failed with
// the reason and never reads as a performed rollback.
func TestUserRollback__KeepsTheFailureWhenTheRestoreFailsToo(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	application, _, previous, current := rolledBackInstance(t,
		map[string]any{"mode": "old"}, map[string]any{"mode": "new"})
	store := &flowStore{applyFailure: func(*unstructured.Unstructured) error { return errInjectedFailure }}
	controller := NewController(store, Options{Volumes: fixedVolumes{}})
	if _, err := controller.acceptRollback(context.Background(), application, rollbackRecord(previous.applied.RenderDigest, current.applied.RenderDigest), now); err != nil {
		t.Fatalf("accept rollback: %v", err)
	}
	application.Status = *store.status
	if _, err := controller.performRollback(context.Background(), application, now.Add(time.Second)); err != nil {
		t.Fatalf("perform rollback: %v", err)
	}
	status := store.status
	if status == nil || status.Phase != PhaseFailed {
		t.Fatalf("status = %+v, want %q", status, PhaseFailed)
	}
	if status.Rollback == nil || status.Rollback.Failed == "" {
		t.Fatalf("rollback = %+v, want the reason kept", status.Rollback)
	}
	if status.Rollback.CompletedAt != nil {
		t.Fatal("a failed rollback reports a completion time")
	}
	condition, found := state.Find(status.Conditions, ConditionRollbackFailed)
	if !found || !strings.Contains(condition.Message, "恢复发起前的版本失败") {
		t.Fatalf("conditions = %+v, want the restore failure named", status.Conditions)
	}
}

// TestUserRollback__RefusesARequestWhoseBaselineMoved covers KOSD-TC-220: a
// confirmation of a preflight the effective version has outgrown is refused,
// and refusing it writes no downstream object.
func TestUserRollback__RefusesARequestWhoseBaselineMoved(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	application, _, previous, _ := rolledBackInstance(t,
		map[string]any{"mode": "old"}, map[string]any{"mode": "new"})
	store := &flowStore{}
	changes := &recordedChanges{}
	controller := NewController(store, Options{Volumes: fixedVolumes{}, Changes: changes})

	if _, err := controller.acceptRollback(context.Background(), application, rollbackRecord(previous.applied.RenderDigest, "sha256:stale"), now); err != nil {
		t.Fatalf("accept rollback: %v", err)
	}
	if len(store.applies) != 0 {
		t.Fatalf("the refused request wrote %d objects", len(store.applies))
	}
	if store.status == nil || store.status.Phase != PhaseReady {
		t.Fatalf("status = %+v, want the phase unchanged", store.status)
	}
	if store.status.Applied == nil || store.status.Applied.DefinitionDigest != application.Status.Applied.DefinitionDigest {
		t.Fatalf("applied = %+v, want the effective baseline kept", store.status.Applied)
	}
	if store.status.Rollback == nil || store.status.Rollback.Failed == "" {
		t.Fatalf("rollback = %+v, want the refusal recorded", store.status.Rollback)
	}
	failed := false
	for _, record := range changes.records {
		failed = failed || (record.Kind == change.KindUserRollback && record.State == change.StateFailed)
	}
	if !failed {
		t.Fatalf("change records = %+v, want a failed user rollback", changes.records)
	}
}

// TestUserRollback__DoesNotOverwriteAnInFlightRollback covers KOSD-C-120: a
// queued rollback record must not replace an accepted rollback or write a
// failure over it; it is consumed and the round resyncs.
func TestUserRollback__DoesNotOverwriteAnInFlightRollback(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	accepted := metav1.NewTime(now)
	cases := []struct {
		name     string
		phase    string
		rollback *v1beta1.RollbackStatus
	}{
		{
			name:  "accepted rollback in flight",
			phase: PhaseUpgrading,
			rollback: &v1beta1.RollbackStatus{
				RenderDigest: "sha256:previous",
				Baseline:     "sha256:effective",
				AcceptedAt:   &accepted,
			},
		},
		{
			name:  "other change in flight",
			phase: PhaseUpgrading,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			application, _, previous, current := rolledBackInstance(t,
				map[string]any{"mode": "old"}, map[string]any{"mode": "new"})
			application.Status.Phase = testCase.phase
			application.Status.Rollback = testCase.rollback
			store := &flowStore{}
			controller := NewController(store, Options{Volumes: fixedVolumes{}})
			record := rollbackRecord(previous.applied.RenderDigest, current.applied.RenderDigest)

			result, err := controller.acceptRollback(context.Background(), application, record, now)
			if err != nil {
				t.Fatalf("accept rollback: %v", err)
			}
			if result.RequeueAfter != readyResync {
				t.Fatalf("requeue = %v, want %v", result.RequeueAfter, readyResync)
			}
			if store.status != nil {
				t.Fatalf("status = %+v, want the in-flight state left untouched", store.status)
			}
			if len(store.applies) != 0 {
				t.Fatalf("applies = %d, want no downstream write", len(store.applies))
			}
			if len(store.deleted) != 1 || store.deleted[0].Name != record.GetName() {
				t.Fatalf("deleted = %+v, want the queued record consumed", store.deleted)
			}
		})
	}
}

// TestSteadyKeepsTheRolledBackBaselineUntilTheSpecMoves covers KOSD-AC-100: the
// version a rollback returned to stays effective while the spec that asked for
// it is unchanged; a later spec write is a new request and upgrades again.
func TestSteadyKeepsTheRolledBackBaselineUntilTheSpecMoves(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	definition := flowDefinition(t, "2.0.0", "1")
	application := flowApplication(t, map[string]any{"mode": "rolled-back"})
	old := flowDefinition(t, "1.0.0", "1")
	previous := flowBaseline(t, application, old, map[string]any{"mode": "rolled-back"})
	current := flowBaseline(t, application, definition, map[string]any{"mode": "upgraded"})
	specDigest, err := SpecDigest(application.Spec)
	if err != nil {
		t.Fatalf("digest the spec: %v", err)
	}
	completed := metav1.NewTime(now)
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus:    v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:         previous.applied,
		PreviousApplied: current.applied,
		Rollback: &v1beta1.RollbackStatus{
			RenderDigest: previous.applied.RenderDigest,
			Baseline:     current.applied.RenderDigest,
			SpecDigest:   specDigest,
			CompletedAt:  &completed,
		},
	}
	store := &flowStore{}
	storeLive(t, store, func() []*unstructured.Unstructured {
		objects, err := convergeApplied(previous.applied)
		if err != nil {
			t.Fatalf("converge the baseline: %v", err)
		}
		return objects
	}())
	controller := NewController(store, Options{Volumes: fixedVolumes{}})

	if _, err := controller.steady(context.Background(), application, definition,
		map[string]any{"mode": "rolled-back"}, CapabilityResult{}, now, false); err != nil {
		t.Fatalf("steady: %v", err)
	}
	if store.status == nil {
		t.Fatal("the round wrote no status")
	}
	if store.status.Phase != PhaseReady || store.status.Applied == nil ||
		store.status.Applied.DefinitionDigest != previous.applied.DefinitionDigest {
		t.Fatalf("status = %+v, want the rolled-back baseline kept", store.status)
	}
	if store.status.Upgrade != nil {
		t.Fatalf("upgrade = %+v, want no upgrade request while the rollback holds", store.status.Upgrade)
	}

	// A spec write is a new request: the held baseline no longer applies.
	application.Spec.Config.Raw = []byte(`{"mode":"written-again"}`)
	if rollbackHolds(application, mustSpecDigest(t, application)) {
		t.Fatal("a written spec still holds the rolled-back baseline")
	}
}

// mustSpecDigest digests one spec, failing the case when it cannot.
func mustSpecDigest(t *testing.T, application *v1beta1.Application) string {
	t.Helper()
	digest, err := SpecDigest(application.Spec)
	if err != nil {
		t.Fatalf("digest the spec: %v", err)
	}
	return digest
}

// versionObject builds one named ConfigMap a version's manifest set writes.
func versionObject(name, mode string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": name, "namespace": "apps"},
		"data":     map[string]any{"mode": mode},
	}}
}

// storedConfigMaps lists the ConfigMaps one store currently holds in a
// namespace, so a case can compare the cluster set before and after a round.
func storedConfigMaps(store *flowStore, namespace string) []string {
	names := make([]string, 0, len(store.objects))
	for key := range store.objects {
		parts := strings.Split(key, "|")
		if len(parts) == 3 && parts[0] == "ConfigMap" && parts[1] == namespace {
			names = append(names, parts[2])
		}
	}
	sort.Strings(names)
	return names
}

// rollbackCleanupInstance builds one instance whose effective version added an
// object the rollback target does not hold and whose target added another the
// effective version does not hold, so a failed rollback has both to clean up.
func rollbackCleanupInstance(t *testing.T) (*v1beta1.Application, *target, *target) {
	t.Helper()
	old := flowDefinition(t, "1.0.0", "1")
	next := flowDefinition(t, "2.0.0", "1")
	application := flowApplication(t, map[string]any{"mode": "new"})
	previous := flowBaseline(t, application, old, map[string]any{"mode": "old"})
	current := flowBaseline(t, application, next, map[string]any{"mode": "new"})
	oldManifests, err := encodeManifests([]*unstructured.Unstructured{versionObject("old-only", "old")})
	if err != nil {
		t.Fatalf("encode the target-only manifest: %v", err)
	}
	currentManifests, err := encodeManifests([]*unstructured.Unstructured{versionObject("added-by-new", "new")})
	if err != nil {
		t.Fatalf("encode the effective-only manifest: %v", err)
	}
	previous.applied.Render = append(previous.applied.Render, oldManifests...)
	current.applied.Render = append(current.applied.Render, currentManifests...)
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus:    v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:         current.applied,
		PreviousApplied: previous.applied,
	}
	return application, previous, current
}

// TestUserRollback__RemovesTheTargetObjectsWhenTheRollbackFails covers
// KOSD-TC-220: the target manifests may already be applied when removing the
// effective version's objects fails, so the restore removes the target-only
// objects too and the cluster ends on the version the user had.
func TestUserRollback__RemovesTheTargetObjectsWhenTheRollbackFails(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	application, previous, current := rollbackCleanupInstance(t)
	store := &flowStore{deleteFailure: func(ref write.Ref) error {
		if ref.Name == "added-by-new" {
			return errInjectedFailure
		}
		return nil
	}}
	controller := NewController(store, Options{Volumes: fixedVolumes{}})

	if _, err := controller.acceptRollback(context.Background(), application,
		rollbackRecord(previous.applied.RenderDigest, current.applied.RenderDigest), now); err != nil {
		t.Fatalf("accept rollback: %v", err)
	}
	application.Status = *store.status
	store.applies = nil
	if _, err := controller.performRollback(context.Background(), application, now.Add(time.Second)); err != nil {
		t.Fatalf("perform rollback: %v", err)
	}
	status := store.status
	if status == nil || status.Phase != PhaseReady {
		t.Fatalf("status = %+v, want the effective version kept at %q", status, PhaseReady)
	}
	if status.Rollback == nil || status.Rollback.Failed == "" {
		t.Fatalf("rollback = %+v, want the failure reason kept", status.Rollback)
	}
	if status.Applied == nil || status.Applied.DefinitionDigest != current.applied.DefinitionDigest {
		t.Fatalf("applied = %+v, want the version the user had", status.Applied)
	}
	objects := storedConfigMaps(store, "apps")
	if !equalStrings(objects, []string{"added-by-new", "web"}) {
		t.Fatalf("cluster objects = %v, want the effective version's set without the target-only object", objects)
	}
}

// TestUserRollback__FailsWhenTheTargetCleanupFails covers KOSD-TC-220: a restore
// that cannot remove the target-only objects does not report Ready, because the
// cluster no longer holds the version the user had.
func TestUserRollback__FailsWhenTheTargetCleanupFails(t *testing.T) {
	application, _, _ := rollbackCleanupInstance(t)
	application.Status.Rendered = []v1beta1.ObjectRef{
		{Version: "v1", Kind: "ConfigMap", Namespace: "apps", Name: "web"},
		{Version: "v1", Kind: "ConfigMap", Namespace: "apps", Name: "added-by-new"},
	}
	store := &flowStore{deleteFailure: func(ref write.Ref) error {
		if ref.Name == "old-only" {
			return errInjectedFailure
		}
		return nil
	}}
	controller := NewController(store, Options{Volumes: fixedVolumes{}})
	target := []*unstructured.Unstructured{versionObject("old-only", "old")}

	if _, err := controller.restoreAfterRollback(context.Background(), application,
		"回滚无法撤除新版本的对象：injected write failure", "request-1", target); err != nil {
		t.Fatalf("restore the effective version: %v", err)
	}
	status := store.status
	if status == nil || status.Phase != PhaseFailed {
		t.Fatalf("status = %+v, want %q", status, PhaseFailed)
	}
	if status.Rollback == nil || !strings.Contains(status.Rollback.Failed, "清理回滚目标对象失败") {
		t.Fatalf("rollback = %+v, want the cleanup failure named", status.Rollback)
	}
	if !strings.Contains(status.Rollback.Failed, "回滚无法撤除新版本的对象") {
		t.Fatalf("rollback = %+v, want the original failure kept", status.Rollback)
	}
}

// equalStrings compares two string slices.
func equalStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}
