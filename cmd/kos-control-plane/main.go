// Command kos-control-plane is the deployable control-plane process: it serves
// the account and domain API browsers and extensions use (KOSD-C-12,
// KOSD-C-63), refreshes the contribution projection from the live components
// (KOSD-C-28) and runs every kernel reconcile subject in this one process
// (KOSD-C-03, KOSD-C-04, ADR-011).
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/approval"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/install"
	"github.com/tsic404/kosd/pkg/kernel"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "authorize-reads" {
		if err := runAuthorizeReads(os.Args[2:]); err != nil {
			slog.Error("kos-control-plane authorize-reads stopped", "error", err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "write-executor" {
		if err := runWriteExecutor(os.Args[2:]); err != nil {
			slog.Error("kos-control-plane write-executor stopped", "error", err)
			os.Exit(1)
		}
		return
	}
	if err := run(); err != nil {
		slog.Error("kos-control-plane stopped", "error", err)
		os.Exit(1)
	}
}

// run parses the flags, assembles the process and serves until it is asked to
// stop. The flag set is what the Deployment manifest passes, so the assembly
// under test is the assembly the cluster runs.
func run() error {
	options, err := kernel.ParseOptions(os.Args[1:])
	if err != nil {
		return fmt.Errorf("parse flags: %w", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	process, err := kernel.Start(ctx, options)
	if err != nil {
		return err
	}
	defer process.Close()
	return process.Serve()
}

// runAuthorizeReads runs the installation's read-grant controller. It is a
// separate process with its own service account: the control-plane identity
// never writes the cluster-scoped grant (KOSD-C-04).
func runAuthorizeReads(args []string) error {
	set := flag.NewFlagSet("authorize-reads", flag.ContinueOnError)
	namespace := set.String("namespace", api.SystemNamespace, "namespace carrying the kernel read-group handoff")
	packages := set.String("packages", install.PackageDirectory, "directory the installed components' packages are read from")
	interval := set.Duration("interval", 5*time.Second, "how often the controller reconciles")
	executorNamespace := set.String("executor-namespace", api.SystemNamespace, "namespace the extension executor's identity lives in")
	var applications repeatedFlag
	set.Var(&applications, "application", "application namespace the installation approved for extension writes; repeatable")
	var approvalArg approvalFlag
	set.Var(&approvalArg, "shared-class-delete-approvals",
		"canonical JSON object carrying the shared-class delete approval revision and entries")
	if err := set.Parse(args); err != nil {
		if strings.Contains(err.Error(), approval.CodeInvalid) {
			return err
		}
		return fmt.Errorf("%s: %w", approval.CodeInvalid, err)
	}
	var approvals *approval.Input
	if approvalArg.set {
		parsed, err := approval.ParseStartup(approvalArg.value)
		if err != nil {
			return fmt.Errorf("%s: %w", approval.CodeInvalid, err)
		}
		approvals = parsed
	}
	config, err := rest.InClusterConfig()
	if err != nil {
		return fmt.Errorf("read the in-cluster config: %w", err)
	}
	client, err := dynamic.NewForConfig(config)
	if err != nil {
		return fmt.Errorf("build the dynamic client: %w", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return extension.RunReadGrantController(ctx, client, extension.ReadGrantOptions{
		Namespace:                  *namespace,
		Interval:                   *interval,
		Artifacts:                  extension.DirectoryArtifacts{Root: *packages},
		Applications:               applications,
		ExecutorNamespace:          *executorNamespace,
		SharedClassDeleteApprovals: approvals,
	})
}

// approvalFlag refuses a repeated approval parameter (KOSD-C-125, ADM-C-71).
type approvalFlag struct {
	set   bool
	value string
}

// String implements flag.Value.
func (f *approvalFlag) String() string { return f.value }

// Set implements flag.Value.
func (f *approvalFlag) Set(value string) error {
	if f.set {
		return approval.CodeError(approval.CodeInvalid, "shared-class-delete approvals may be given only once")
	}
	f.set = true
	f.value = value
	return nil
}

// repeatedFlag collects a flag that may be given more than once.
type repeatedFlag []string

// String implements flag.Value.
func (f *repeatedFlag) String() string { return strings.Join(*f, ",") }

// Set implements flag.Value.
func (f *repeatedFlag) Set(value string) error {
	*f = append(*f, value)
	return nil
}
