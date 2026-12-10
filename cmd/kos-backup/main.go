// Command kos-backup is the worker entry an installation's --backup-image
// runs: the schedule CronJob executes "kos-backup trigger --namespace ...
// --policy ..." (KOSD-C-41). The published control-plane image carries it
// beside kos-control-plane, so one digest can serve both the Deployment and
// the schedule job.
package main

import (
	"fmt"
	"io"
	"os"

	"github.com/tsic404/kosd/pkg/backup/trigger"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run executes the worker entry and returns the process exit status, so the
// argument and failure contract is testable without exiting the test binary
// (KOSD-C-41).
func run(args []string, stdout, stderr io.Writer) int {
	if err := trigger.Run(args, stdout); err != nil {
		fmt.Fprintln(stderr, "kos-backup:", err)
		return 1
	}
	return 0
}
