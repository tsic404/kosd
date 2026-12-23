package harness

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/tsic404/kosd/pkg/kernel"
)

// KernelProcess is the control-plane process assembled by its own builder over
// the acceptance cluster. It runs every kernel loop and the extension install
// pass, so a case observes delivery through the same sweep a deployment runs
// (KOSD-C-06, KOSD-C-79).
type KernelProcess struct {
	// PackagesPath is the directory the process reads extension packages from.
	PackagesPath string
	// DatabasePath is the control-plane database the process opened.
	DatabasePath string

	process *kernel.Process
	cancel  context.CancelFunc
}

// StartKernel builds and runs the control-plane process over this cluster.
// source resolves the implementation the process hosts for one declared
// extension controller; nil leaves every declared controller unavailable, as
// the shipped binary does (KOSD-C-20). prepare stages the packages the process
// reads, before the first install pass, so a component created ahead of the
// process is active in that pass. The process does not serve HTTP: the cases
// that need the delivery loops read them from the process itself.
func (c *Cluster) StartKernel(t *testing.T, source kernel.ControllerSource, prepare func(packages string)) *KernelProcess {
	t.Helper()
	workspace := t.TempDir()
	packages := filepath.Join(workspace, "packages")
	if err := os.MkdirAll(packages, 0o755); err != nil {
		t.Fatalf("create the package directory: %v", err)
	}
	if prepare != nil {
		prepare(packages)
	}
	database := filepath.Join(workspace, "kos.db")
	seedOwner(t, database)
	kubeconfig := writeKubeconfig(t, c, workspace)

	ctx, cancel := context.WithCancel(context.Background())
	process, err := kernel.Start(ctx, kernel.Options{
		Address:          "127.0.0.1:0",
		Kubeconfig:       kubeconfig,
		DatabasePath:     database,
		PackagesPath:     packages,
		BackupRoot:       filepath.Join(workspace, "backup"),
		ConsoleOrigin:    ConsoleOrigin,
		ControllerSource: source,
	})
	if err != nil {
		cancel()
		t.Fatalf("start the control-plane process: %v", err)
	}
	started := &KernelProcess{PackagesPath: packages, DatabasePath: database, process: process, cancel: cancel}
	t.Cleanup(func() {
		cancel()
		process.Close()
	})
	return started
}

// WritePackage stages one packed extension under the process's package
// directory and returns the reference a component names (KOSD-C-17).
func WritePackage(t *testing.T, packages, name string, content []byte) string {
	t.Helper()
	reference := "dist/" + name + ".tar.gz"
	path := filepath.Join(packages, filepath.FromSlash(reference))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("create the package directory for %s: %v", name, err)
	}
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatalf("write the package %s: %v", name, err)
	}
	return reference
}
