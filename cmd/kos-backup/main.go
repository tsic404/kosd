// Command kos-backup is the worker entry an installation's --backup-image
// runs: the schedule CronJob executes "kos-backup trigger --namespace ...
// --policy ..." (KOSD-C-41). The published control-plane image carries it
// beside kos-control-plane, so one digest can serve both the Deployment and
// the schedule job.
package main

import (
	"fmt"
	"os"

	"github.com/tsic404/kosd/pkg/backup/trigger"
)

func main() {
	if err := trigger.Run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "kos-backup:", err)
		os.Exit(1)
	}
}
