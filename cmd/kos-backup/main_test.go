package main

import (
	"bytes"
	"strings"
	"testing"
)

// TestRun__AcknowledgesTheScheduleInstant pins the worker's success path: the
// only subcommand the schedule job runs acknowledges the instant it was handed
// and exits zero (KOSD-C-41).
func TestRun__AcknowledgesTheScheduleInstant(t *testing.T) {
	var stdout, stderr bytes.Buffer
	status := run([]string{"trigger", "--namespace", "apps", "--policy", "nightly"}, &stdout, &stderr)
	if status != 0 {
		t.Fatalf("run() status = %d, stderr = %q", status, stderr.String())
	}
	if !strings.Contains(stdout.String(), "schedule instant acknowledged") {
		t.Fatalf("stdout = %q, want the acknowledgement", stdout.String())
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want no failure", stderr.String())
	}
}

// TestRun__ExitsNonZeroForAMissingPolicy pins the failure path the CronJob
// relies on: a trigger that names no policy is not reported as a healthy run
// (KOSD-C-41).
func TestRun__ExitsNonZeroForAMissingPolicy(t *testing.T) {
	var stdout, stderr bytes.Buffer
	status := run([]string{"trigger", "--namespace", "apps"}, &stdout, &stderr)
	if status != 1 {
		t.Fatalf("run() status = %d, want 1", status)
	}
	if !strings.Contains(stderr.String(), "needs both --namespace and --policy") {
		t.Fatalf("stderr = %q, want the policy refusal", stderr.String())
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want nothing acknowledged", stdout.String())
	}
}
