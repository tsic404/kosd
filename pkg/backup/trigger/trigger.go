// Package trigger is the worker entry a policy's schedule Job runs (KOSD-C-41).
//
// The CronJob's lastScheduleTime is the instant the reconciler turns into a
// run; the container's exit status is what keeps a job that never started from
// being reported as a healthy policy (C-04, C-41). The entry therefore only
// validates the schedule it was handed and acknowledges it: the copy and the
// checksum stay on the control-plane worker, outside the reconcile round
// (C-42, C-57). The name and flags live here so the controller and the binary
// share one contract, and a command that names no shipped entry fails a test
// instead of first failing in a cluster.
package trigger

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
)

const (
	// Command is the executable a schedule Job runs; cmd/kos-backup installs it
	// under this name.
	Command = "kos-backup"
	// Subcommand is the only action the entry implements.
	Subcommand = "trigger"
)

// Run executes the worker entry with the arguments after the executable name.
func Run(args []string, stdout io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: %s %s --namespace <namespace> --policy <name>", Command, Subcommand)
	}
	if args[0] != Subcommand {
		return fmt.Errorf("unknown subcommand %q: only %q is implemented", args[0], Subcommand)
	}
	set := flag.NewFlagSet(Command+" "+Subcommand, flag.ContinueOnError)
	set.SetOutput(io.Discard)
	namespace := set.String("namespace", "", "namespace of the policy whose schedule fired")
	policy := set.String("policy", "", "name of the policy whose schedule fired")
	if err := set.Parse(args[1:]); err != nil {
		return err
	}
	if strings.TrimSpace(*namespace) == "" || strings.TrimSpace(*policy) == "" {
		return errors.New("trigger needs both --namespace and --policy")
	}
	if set.NArg() > 0 {
		return fmt.Errorf("trigger takes no positional arguments: %q", set.Args())
	}
	fmt.Fprintf(stdout, "%s %s/%s: schedule instant acknowledged\n", Subcommand, *namespace, *policy)
	return nil
}
