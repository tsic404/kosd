package controlplane

import (
	"context"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/backup/drill"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// storedBackupPolicy builds one BackupPolicy with the given run history and the
// last entry as its newest run.
func storedBackupPolicy(uid string, runs []v1beta1.BackupRecord, deleting bool) *unstructured.Unstructured {
	policy := &v1beta1.BackupPolicy{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "BackupPolicy"},
		ObjectMeta: metav1.ObjectMeta{Name: "nightly", Namespace: "apps", UID: types.UID(uid)},
		Spec: v1beta1.BackupPolicySpec{
			Owner: "alice", Selector: "backup=true", Schedule: "0 3 * * *",
			Consistency: v1beta1.BackupConsistencyCrash,
			Target:      v1beta1.BackupTarget{Path: "/var/lib/kosd/backup/targets/primary", FailureDomain: "node:node-b"},
		},
	}
	if len(runs) > 0 {
		policy.Status.Runs = append([]v1beta1.BackupRecord(nil), runs...)
		last := runs[len(runs)-1]
		policy.Status.LastBackup = &last
	}
	if deleting {
		now := metav1.Now()
		policy.DeletionTimestamp = &now
	}
	document, err := runtime.DefaultUnstructuredConverter.ToUnstructured(policy)
	if err != nil {
		panic(err)
	}
	return &unstructured.Unstructured{Object: document}
}

func drillRuns() []v1beta1.BackupRecord {
	base := metav1.Now()
	older := metav1.NewTime(base.Add(-2 * time.Hour))
	newer := metav1.NewTime(base.Add(-1 * time.Hour))
	return []v1beta1.BackupRecord{
		{Path: "/backups/apps/nightly/older", Succeeded: true, CompletedAt: &older},
		{Path: "/backups/apps/nightly/newer", Succeeded: true, CompletedAt: &newer},
		{Path: "/backups/apps/nightly/failed", Succeeded: false, CompletedAt: &base, Reason: "备份写入失败"},
	}
}

// TestBackupPolicyDrill__accepts_the_latest_successful_run_and_creates_one_job
// covers KOSD-C-83: the action names only the policy and action, targets the
// newest successful run (a newer failure never qualifies), and writes one
// deterministic RestoreJob for it.
func TestBackupPolicyDrill__accepts_the_latest_successful_run_and_creates_one_job(t *testing.T) {
	runs := drillRuns()
	stored := storedBackupPolicy("uid-nightly", runs, false)
	client := seededDynamic(t, stored)
	trail := &actionTrail{}
	server := actionServer(t, client, func(config *Config) {
		config.Auditor = trail
		config.Actor = func(context.Context) string { return "alice" }
	}, stored)

	answer := actionAnswer(t, sendAction(t, server, map[string]any{
		"kind": "BackupPolicy", "namespace": "apps", "name": "nightly", "action": "drill",
	}))
	if !answer.Accepted || answer.Idempotent {
		t.Fatalf("answer = %+v, want a first accepted drill", answer)
	}
	if answer.Ref == nil || answer.Ref.Kind != "BackupPolicy" || answer.Ref.Namespace != "apps" || answer.Ref.Name != "nightly" {
		t.Fatalf("ref = %+v, want the policy reference", answer.Ref)
	}

	name := drill.JobName("uid-nightly", "apps", "nightly", runs[1].Path)
	job := dynamicObject(t, client, kernelTypeOf(t, "RestoreJob"), "apps", name)
	if got, _, _ := unstructured.NestedString(job.Object, "spec", "policy"); got != "nightly" {
		t.Fatalf("spec.policy = %q, want nightly", got)
	}
	if got, _, _ := unstructured.NestedString(job.Object, "spec", "run"); got != runs[1].Path {
		t.Fatalf("spec.run = %q, want the newest successful run %q", got, runs[1].Path)
	}
	if got, _, _ := unstructured.NestedString(job.Object, "spec", "owner"); got != "alice" {
		t.Fatalf("spec.owner = %q, want the creating session alice", got)
	}
	if isDrill, _, _ := unstructured.NestedBool(job.Object, "spec", "drill"); !isDrill {
		t.Fatalf("spec.drill = %v, want true", isDrill)
	}
	labels := job.GetLabels()
	if labels[markers.ManagedBy] != write.ManagedByValue || labels[drill.Label] != "true" {
		t.Fatalf("labels = %v, want managed-by and the drill label", labels)
	}
	if len(trail.records) != 1 || trail.records[0].Result != ResultAccepted ||
		trail.records[0].Object.Kind != "BackupPolicy" || trail.records[0].Object.Name != "nightly" {
		t.Fatalf("audit rows = %+v, want one accepted drill on the policy", trail.records)
	}
}

// TestBackupPolicyDrill__recordsTheSessionOwnerAndDedupesAcrossCallers covers
// KOSD-C-60 and KOSD-C-83: a global Owner may drill another account's policy,
// the created RestoreJob belongs to the session identity that asked, and a
// repeat submission by another authorized identity addresses the same job
// without rewriting its owner or creating a second drill.
func TestBackupPolicyDrill__recordsTheSessionOwnerAndDedupesAcrossCallers(t *testing.T) {
	runs := drillRuns()
	stored := storedBackupPolicy("uid-nightly", runs, false)
	client := seededDynamic(t, stored)
	actor := "root"
	server := actionServer(t, client, func(config *Config) {
		config.Actor = func(context.Context) string { return actor }
	}, stored)
	body := map[string]any{
		"kind": "BackupPolicy", "namespace": "apps", "name": "nightly", "action": "drill",
	}

	first := actionAnswer(t, sendAction(t, server, body))
	if !first.Accepted || first.Idempotent {
		t.Fatalf("first answer = %+v, want a fresh acceptance", first)
	}
	name := drill.JobName("uid-nightly", "apps", "nightly", runs[1].Path)
	job := dynamicObject(t, client, kernelTypeOf(t, "RestoreJob"), "apps", name)
	if got, _, _ := unstructured.NestedString(job.Object, "spec", "owner"); got != "root" {
		t.Fatalf("spec.owner = %q, want the creating session root, not the policy owner", got)
	}
	before := job.DeepCopy()

	actor = "alice"
	second := actionAnswer(t, sendAction(t, server, body))
	if !second.Accepted || !second.Idempotent {
		t.Fatalf("second answer = %+v, want the same drill accepted idempotently", second)
	}
	after := dynamicObject(t, client, kernelTypeOf(t, "RestoreJob"), "apps", name)
	if !reflect.DeepEqual(after.Object, before.Object) {
		t.Fatalf("a repeated submission rewrote the existing drill: before %v, after %v", before.Object, after.Object)
	}
	items, err := client.Resource(kernelTypeOf(t, "RestoreJob").GVR()).Namespace("apps").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list restore jobs: %v", err)
	}
	if len(items.Items) != 1 {
		t.Fatalf("restore jobs = %d, want the one drill job", len(items.Items))
	}
}

// TestBackupPolicyDrill__refusesANameOwnedByAnotherObject covers KOSD-C-83: a
// deterministic name already held by a non-drill RestoreJob or by a drill for
// another run is a readable conflict, never an idempotent acceptance, and the
// existing object is left unchanged; the authentic drill still repeats
// idempotently.
func TestBackupPolicyDrill__refusesANameOwnedByAnotherObject(t *testing.T) {
	runs := drillRuns()
	stored := storedBackupPolicy("uid-nightly", runs, false)
	name := drill.JobName("uid-nightly", "apps", "nightly", runs[1].Path)

	cases := []struct {
		name     string
		existing *unstructured.Unstructured
	}{
		{
			name: "ordinary restore job",
			existing: &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": api.Group + "/v1beta1", "kind": "RestoreJob",
				"metadata": map[string]any{
					"name": name, "namespace": "apps", "uid": "uid-existing",
					"labels": map[string]any{markers.ManagedBy: write.ManagedByValue},
				},
				"spec": map[string]any{
					"owner": "alice", "policy": "nightly", "run": runs[1].Path,
				},
			}},
		},
		{
			name: "drill for another run",
			existing: &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": api.Group + "/v1beta1", "kind": "RestoreJob",
				"metadata": map[string]any{
					"name": name, "namespace": "apps", "uid": "uid-existing",
					"labels": map[string]any{markers.ManagedBy: write.ManagedByValue, drill.Label: "true"},
				},
				"spec": map[string]any{
					"owner": "alice", "policy": "nightly", "run": runs[0].Path, "drill": true,
				},
			}},
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			client := seededDynamic(t, stored, test.existing)
			server := actionServer(t, client, func(config *Config) {
				config.Actor = func(context.Context) string { return "alice" }
			}, stored)
			recorder := sendAction(t, server, map[string]any{
				"kind": "BackupPolicy", "namespace": "apps", "name": "nightly", "action": "drill",
			})
			if recorder.Code != http.StatusConflict {
				t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusConflict, recorder.Body)
			}
			failure := routingFailure(t, recorder)
			if failure.Code != CodeConflict || failure.Object == nil || failure.Object.Name != name {
				t.Fatalf("failure = %+v, want a conflict naming %q", failure, name)
			}
			after := dynamicObject(t, client, kernelTypeOf(t, "RestoreJob"), "apps", name)
			if !reflect.DeepEqual(after.Object, test.existing.Object) {
				t.Fatalf("the conflicting object changed: before %v, after %v", test.existing.Object, after.Object)
			}
			items, err := client.Resource(kernelTypeOf(t, "RestoreJob").GVR()).Namespace("apps").List(context.Background(), metav1.ListOptions{})
			if err != nil {
				t.Fatalf("list restore jobs: %v", err)
			}
			if len(items.Items) != 1 {
				t.Fatalf("restore jobs = %d, want only the pre-existing object", len(items.Items))
			}
		})
	}

	t.Run("authentic drill repeats idempotently", func(t *testing.T) {
		existing := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": api.Group + "/v1beta1", "kind": "RestoreJob",
			"metadata": map[string]any{
				"name": name, "namespace": "apps", "uid": "uid-existing",
				"labels": map[string]any{markers.ManagedBy: write.ManagedByValue, drill.Label: "true"},
			},
			"spec": map[string]any{
				"owner": "alice", "policy": "nightly", "run": runs[1].Path, "drill": true,
			},
			"status": map[string]any{
				"phase": v1beta1.RestorePhaseSucceeded, "diffs": []any{map[string]any{"item": "files"}},
			},
		}}
		client := seededDynamic(t, stored, existing)
		server := actionServer(t, client, func(config *Config) {
			config.Actor = func(context.Context) string { return "root" }
		}, stored)
		answer := actionAnswer(t, sendAction(t, server, map[string]any{
			"kind": "BackupPolicy", "namespace": "apps", "name": "nightly", "action": "drill",
		}))
		if !answer.Accepted || !answer.Idempotent {
			t.Fatalf("answer = %+v, want the existing drill accepted idempotently", answer)
		}
		after := dynamicObject(t, client, kernelTypeOf(t, "RestoreJob"), "apps", name)
		if !reflect.DeepEqual(after.Object, existing.Object) {
			t.Fatalf("a repeat drill changed the settled job: before %v, after %v", existing.Object, after.Object)
		}
	})
}

// TestBackupPolicyDrill__repeat_submission_returns_same_job covers KOSD-C-83:
// a repeated submission for the same target run addresses the same drill and
// creates no second RestoreJob.
func TestBackupPolicyDrill__repeat_submission_returns_same_job(t *testing.T) {
	runs := drillRuns()
	stored := storedBackupPolicy("uid-nightly", runs, false)
	client := seededDynamic(t, stored)
	server := actionServer(t, client, nil, stored)
	body := map[string]any{
		"kind": "BackupPolicy", "namespace": "apps", "name": "nightly", "action": "drill",
	}

	first := actionAnswer(t, sendAction(t, server, body))
	second := actionAnswer(t, sendAction(t, server, body))
	if !first.Accepted || first.Idempotent {
		t.Fatalf("first answer = %+v, want a fresh acceptance", first)
	}
	if !second.Accepted || !second.Idempotent {
		t.Fatalf("second answer = %+v, want an idempotent acceptance", second)
	}
	if second.Ref == nil || first.Ref == nil || second.Ref.Name != first.Ref.Name {
		t.Fatalf("refs = %+v / %+v, want the same policy reference", first.Ref, second.Ref)
	}

	items, err := client.Resource(kernelTypeOf(t, "RestoreJob").GVR()).Namespace("apps").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list restore jobs: %v", err)
	}
	if len(items.Items) != 1 {
		t.Fatalf("restore jobs = %d, want the one drill job", len(items.Items))
	}
}

// TestBackupPolicyDrill__refuses_policy_without_a_successful_run covers
// KOSD-C-83: a policy with no successful run is refused with a readable failure
// and neither creates a RestoreJob nor rewrites the policy status.
func TestBackupPolicyDrill__refuses_policy_without_a_successful_run(t *testing.T) {
	runs := []v1beta1.BackupRecord{
		{Path: "/backups/apps/nightly/failed", Succeeded: false, Reason: "备份写入失败"},
	}
	stored := storedBackupPolicy("uid-nightly", runs, false)
	before := stored.DeepCopy()
	client := seededDynamic(t, stored)
	server := actionServer(t, client, nil, stored)

	recorder := sendAction(t, server, map[string]any{
		"kind": "BackupPolicy", "namespace": "apps", "name": "nightly", "action": "drill",
	})
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusBadRequest, recorder.Body)
	}
	failure := routingFailure(t, recorder)
	if failure.Code != CodeInvalidField || !strings.Contains(failure.Message, "没有成功完成") {
		t.Fatalf("failure = %+v, want an invalid_field naming the missing successful run", failure)
	}
	items, err := client.Resource(kernelTypeOf(t, "RestoreJob").GVR()).Namespace("apps").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list restore jobs: %v", err)
	}
	if len(items.Items) != 0 {
		t.Fatalf("restore jobs = %d, want none for a policy without a successful run", len(items.Items))
	}
	after := dynamicObject(t, client, kernelTypeOf(t, "BackupPolicy"), "apps", "nightly")
	if !reflect.DeepEqual(after.Object, before.Object) {
		t.Fatalf("policy changed: %v", after.Object)
	}
}

// TestBackupPolicyDrill__refuses_unknown_action_missing_policy_and_denied_writer
// covers C-12/C-33/C-59: only drill is accepted, a missing or deleting policy
// answers its own failure, and a refused writer creates nothing.
func TestBackupPolicyDrill__refuses_unknown_action_missing_policy_and_denied_writer(t *testing.T) {
	runs := drillRuns()
	stored := storedBackupPolicy("uid-nightly", runs, false)

	t.Run("unknown action", func(t *testing.T) {
		server := actionServer(t, seededDynamic(t, stored), nil, stored)
		recorder := sendAction(t, server, map[string]any{
			"kind": "BackupPolicy", "namespace": "apps", "name": "nightly", "action": "restore",
		})
		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusBadRequest, recorder.Body)
		}
		if failure := routingFailure(t, recorder); failure.Code != CodeInvalidField {
			t.Fatalf("failure = %+v, want invalid_field", failure)
		}
	})

	t.Run("missing policy", func(t *testing.T) {
		server := actionServer(t, seededDynamic(t), nil)
		recorder := sendAction(t, server, map[string]any{
			"kind": "BackupPolicy", "namespace": "apps", "name": "nightly", "action": "drill",
		})
		if recorder.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusNotFound, recorder.Body)
		}
		failure := routingFailure(t, recorder)
		if failure.Code != CodeNotFound || failure.Object == nil || failure.Object.Name != "nightly" {
			t.Fatalf("failure = %+v, want not_found naming nightly", failure)
		}
	})

	t.Run("deleting policy", func(t *testing.T) {
		deleting := storedBackupPolicy("uid-nightly", runs, true)
		server := actionServer(t, seededDynamic(t, deleting), nil, deleting)
		recorder := sendAction(t, server, map[string]any{
			"kind": "BackupPolicy", "namespace": "apps", "name": "nightly", "action": "drill",
		})
		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusBadRequest, recorder.Body)
		}
		if failure := routingFailure(t, recorder); failure.Code != CodeInvalidField {
			t.Fatalf("failure = %+v, want invalid_field", failure)
		}
	})

	t.Run("denied writer", func(t *testing.T) {
		client := seededDynamic(t, stored)
		server := actionServer(t, client, func(config *Config) {
			config.Authorizer = actionDenier{}
		}, stored)
		recorder := sendAction(t, server, map[string]any{
			"kind": "BackupPolicy", "namespace": "apps", "name": "nightly", "action": "drill",
		})
		if recorder.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusForbidden, recorder.Body)
		}
		if failure := routingFailure(t, recorder); failure.Code != CodePermissionDenied {
			t.Fatalf("failure = %+v, want permission_denied", failure)
		}
		items, err := client.Resource(kernelTypeOf(t, "RestoreJob").GVR()).Namespace("apps").List(context.Background(), metav1.ListOptions{})
		if err != nil {
			t.Fatalf("list restore jobs: %v", err)
		}
		if len(items.Items) != 0 {
			t.Fatalf("restore jobs = %d, want none for a denied writer", len(items.Items))
		}
	})
}
