package trigger

import (
	"io"
	"strings"
	"testing"
)

// TestRun__AcknowledgesTheScheduledPolicy covers the command the controller
// writes into the CronJob: the entry accepts both flags and names the policy
// whose instant fired (C-04, C-41).
func TestRun__AcknowledgesTheScheduledPolicy(t *testing.T) {
	var output strings.Builder
	if err := Run([]string{"trigger", "--namespace", "kos-system", "--policy", "qa-test"}, &output); err != nil {
		t.Fatalf("the schedule command was refused: %v", err)
	}
	if got := output.String(); !strings.Contains(got, "kos-system/qa-test") {
		t.Fatalf("output %q does not name the policy", got)
	}
}

// TestRun__RejectsAnUnknownSubcommand covers a CronJob command that names
// another action or binary: the job must fail instead of reporting an instant
// it never acknowledged.
func TestRun__RejectsAnUnknownSubcommand(t *testing.T) {
	for _, args := range [][]string{
		{"pack", "--namespace", "kos-system", "--policy", "qa-test"},
		{"kos-control-plane", "trigger"},
		{},
	} {
		if err := Run(args, io.Discard); err == nil {
			t.Fatalf("arguments %q were accepted", args)
		}
	}
}

// TestRun__RequiresThePolicyItTriggers covers a command that omits its target:
// an instant without a policy names no schedule and must fail.
func TestRun__RequiresThePolicyItTriggers(t *testing.T) {
	for _, args := range [][]string{
		{"trigger"},
		{"trigger", "--namespace", "kos-system"},
		{"trigger", "--policy", "qa-test"},
	} {
		if err := Run(args, io.Discard); err == nil {
			t.Fatalf("arguments %q were accepted", args)
		}
	}
}
