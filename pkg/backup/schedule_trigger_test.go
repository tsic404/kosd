package backup

import (
	"io"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/backup/trigger"
)

// TestScheduleDocument__CommandRunsTheWorkerEntry takes the command the
// reconciler writes into the CronJob and runs it through the worker entry the
// image installs: the two halves of the schedule trigger are checked against
// each other, so a command that names no shipped entry fails here instead of
// first failing in a cluster (C-04, C-41).
func TestScheduleDocument__CommandRunsTheWorkerEntry(t *testing.T) {
	policy := &v1beta1.BackupPolicy{}
	policy.Name = "qa-test"
	policy.Namespace = "kos-system"
	policy.UID = "uid-qa"
	policy.Spec.Schedule = "*/1 * * * *"

	document := scheduleDocument(policy, testWorkerImage)
	containers, found, err := unstructured.NestedSlice(document.Object, "spec", "jobTemplate", "spec", "template", "spec", "containers")
	if err != nil || !found || len(containers) != 1 {
		t.Fatalf("the CronJob carries containers %v (found %t, err %v)", containers, found, err)
	}
	container, ok := containers[0].(map[string]any)
	if !ok {
		t.Fatalf("the container is %T", containers[0])
	}
	if image, _ := container["image"].(string); image != testWorkerImage {
		t.Fatalf("image = %q, want %q", image, testWorkerImage)
	}
	raw, ok := container["command"].([]any)
	if !ok || len(raw) < 2 {
		t.Fatalf("command = %v", container["command"])
	}
	command := make([]string, len(raw))
	for index, part := range raw {
		text, ok := part.(string)
		if !ok {
			t.Fatalf("command part %d is %T", index, part)
		}
		command[index] = text
	}
	if command[0] != trigger.Command {
		t.Fatalf("the command runs %q, which the image does not install", command[0])
	}
	if command[1] != trigger.Subcommand {
		t.Fatalf("the command runs %q, want %q", command[1], trigger.Subcommand)
	}
	if !flagValue(command[2:], "--namespace", policy.Namespace) {
		t.Fatalf("command = %q does not name namespace %q", command, policy.Namespace)
	}
	if !flagValue(command[2:], "--policy", policy.Name) {
		t.Fatalf("command = %q does not name policy %q", command, policy.Name)
	}
	if err := trigger.Run(command[1:], io.Discard); err != nil {
		t.Fatalf("the command the CronJob writes is refused by the worker entry: %v", err)
	}
}

// flagValue reports whether the argument after name equals want.
func flagValue(args []string, name, want string) bool {
	for index := range len(args) - 1 {
		if args[index] == name && args[index+1] == want {
			return true
		}
	}
	return false
}
