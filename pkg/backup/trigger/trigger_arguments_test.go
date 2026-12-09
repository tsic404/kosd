package trigger

import (
	"io"
	"strings"
	"testing"
)

// TestRun__RejectsArgumentsBeyondThePolicyFlags pins the trigger entry's
// argument decision (BACKUP-TC-69 / KOSD-C-41): a malformed flag and a positional argument
// both fail the job instead of acknowledging an instant it did not name.
func TestRun__RejectsArgumentsBeyondThePolicyFlags(t *testing.T) {
	for _, args := range [][]string{
		{"trigger", "--namespace", "kos-system", "--policy", "qa-test", "extra"},
		{"trigger", "--namespace"},
		{"trigger", "--unknown", "value", "--namespace", "kos-system", "--policy", "qa-test"},
	} {
		if err := Run(args, io.Discard); err == nil {
			t.Fatalf("arguments %q were accepted", args)
		}
	}
}

// TestRun__RejectsAnEmptyNamespaceOrPolicy pins that whitespace is not a name
// (BACKUP-TC-69 / KOSD-C-41):
// an instant handed to the entry must name a real policy.
func TestRun__RejectsAnEmptyNamespaceOrPolicy(t *testing.T) {
	var output strings.Builder
	for _, args := range [][]string{
		{"trigger", "--namespace", "   ", "--policy", "qa-test"},
		{"trigger", "--namespace", "kos-system", "--policy", "\t"},
	} {
		if err := Run(args, &output); err == nil {
			t.Fatalf("arguments %q were accepted", args)
		}
	}
	if output.Len() != 0 {
		t.Fatalf("a refused trigger acknowledged %q", output.String())
	}
}
