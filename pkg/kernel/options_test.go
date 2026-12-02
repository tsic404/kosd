package kernel

import (
	"path/filepath"
	"testing"

	"github.com/tsic404/kosd/pkg/install"
)

// TestControlPlaneStateStaysInTheMountedDirectory pins the defaults the
// deployment relies on: the database the process opens sits under the state
// directory the workload mounts from a claim, so a pod rebuild opens the same
// database (KOSD-C-56, KOSD-C-61). The volume backup/restore root keeps the
// path deployments already use instead of following the database (C-42).
func TestControlPlaneStateStaysInTheMountedDirectory(t *testing.T) {
	if directory := filepath.Dir(DefaultDatabasePath); directory != install.StateDirectory {
		t.Fatalf("the default database lives in %q, the workload mounts %q", directory, install.StateDirectory)
	}
	if want := "/var/lib/kosd/backup"; DefaultBackupRoot != want {
		t.Fatalf("the volume backup root is %q, want the unchanged %q", DefaultBackupRoot, want)
	}
}
