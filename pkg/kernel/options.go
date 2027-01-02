// Package kernel assembles the deployable control-plane process: one process
// serves the read projection and runs every kernel reconcile subject
// (KOSD-C-03, KOSD-C-04, ADR-011). The deployment manifest starts this process;
// nothing else writes these objects.
package kernel

import (
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/install"
)

// Defaults a deployment may override by flag.
const (
	defaultAddress = ":8080"
	// DefaultDatabasePath is where the control-plane database lives. It sits in
	// the installation's state directory, which the deployment mounts from a
	// claim, so a rebuilt pod opens the same accounts and sessions
	// (KOSD-C-56, KOSD-C-61).
	DefaultDatabasePath = install.DatabasePath
	// DefaultBackupRoot is where the backup worker reaches the volume data it
	// copies (C-42). It is unchanged by the database's move: deployments that
	// keep volume data here must keep resolving it from the same root.
	DefaultBackupRoot = "/var/lib/kosd/backup"

	// memorySampleInterval keeps the degradation protection measurable
	// (KOSD-C-57). It runs well inside the five-minute window, so one missed
	// read cannot turn the health probe unavailable.
	memorySampleInterval = 10 * time.Second
	// extensionInstallInterval bounds how often the projection is refreshed
	// from the live components (KOSD-C-28).
	extensionInstallInterval = 10 * time.Second
	// installPassTimeout is the hard limit of one install pass.
	installPassTimeout = 30 * time.Second
	// referencePublishTimeout bounds writing the admission configuration an
	// install pass produced. It is a separate deadline because the pass
	// context is cancelled when Install returns, and the publish must still
	// reach the API server (C-99).
	referencePublishTimeout = 30 * time.Second
	// catalogueSyncInterval bounds how often an installable entry's definition
	// is written (KOSD-C-24, KOSD-C-03).
	catalogueSyncInterval = 10 * time.Second
	// legacyRemovalInterval drives the cutover gate and accepted legacy
	// removals while the process runs (KOSD-C-128, KOSD-C-138).
	legacyRemovalInterval = 5 * time.Second
	// sweepInterval is how often the process lists the kernel objects again.
	// The kernel has no watch source yet, so a sweep is what hands a new object
	// to its reconciler; a settled object keeps its own bounded requeue
	// (KOSD-C-06).
	sweepInterval = 10 * time.Second
	// shutdownTimeout bounds the graceful drain after a signal.
	shutdownTimeout = 30 * time.Second
	// serviceAccountNamespaceFile is the namespace Kubernetes mounts into every
	// pod that runs an installation identity.
	serviceAccountNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
)

// Options is the deployment configuration one control-plane process starts
// with. The flags mirror the arguments the Deployment manifest passes; Database
// and Packages name paths an operator may relocate.
type Options struct {
	// Address is the HTTP listen address.
	Address string
	// Namespace is the installation namespace KOS keeps for itself; empty
	// selects this process's ServiceAccount namespace when readable, else
	// api.SystemNamespace (KOSD-C-116, ADM-C-54).
	Namespace string
	// Kubeconfig is the path to a kubeconfig; empty uses the in-cluster
	// configuration.
	Kubeconfig string
	// ManagedCredentialDir is the projected volume directory holding the
	// same-version kubeconfig and expiration pair for an external control
	// plane (KOSD-C-14). Empty selects the formal projected path only when
	// Kubeconfig names /etc/kos/managed/kubeconfig.
	ManagedCredentialDir string
	// CredentialRecordsDir is the read-only directory holding access.json for
	// the dedicated external credential-record client.
	CredentialRecordsDir string
	// DatabasePath is the control-plane database.
	DatabasePath string
	// PackagesPath is the directory extension packages are read from.
	PackagesPath string
	// MemoryLimit is the degradation threshold in bytes; zero selects the
	// default.
	MemoryLimit int64
	// TerminalExecutor names the terminal executor; empty leaves sessions
	// unavailable, kubernetes executes Pod sessions.
	TerminalExecutor string
	// TerminalNodeIsolated asserts that root@node cannot read control-plane
	// credentials; without it node sessions are refused.
	TerminalNodeIsolated bool
	// BackupRoot is the directory the backup worker reaches volume data under.
	BackupRoot string
	// BackupImage is the digest-pinned backup component image a schedule job
	// runs; a policy is blocked without one (KOSD-C-17, KOSD-C-41).
	BackupImage string
	// MigrationImage is the image that runs one migration step (KOSD-C-40).
	MigrationImage string
	// WebhookAddress is the TLS listen address of the reference admission
	// endpoint; empty serves no endpoint and writes no admission configuration
	// (C-99).
	WebhookAddress string
	// WebhookURL is the address the running kernel calls; it must name this
	// process and is used when WebhookService is empty.
	WebhookURL string
	// WebhookService names the in-cluster endpoint as namespace/name:port. A
	// deployment uses it so the running kernel needs no cluster DNS resolution
	// (C-100).
	WebhookService string
	// AuditLogPath is the running kernel's audit log the gate reads for a
	// request's terminal record (C-101); empty leaves every pending write
	// unknown, which keeps uninstalls blocked rather than releasing them.
	AuditLogPath string
	// ExtensionWriterURL is the extension executor's write endpoint; empty
	// leaves extension writes on the control plane's own identity, which only a
	// read-only or test assembly may do (ADR-048).
	ExtensionWriterURL string
	// ServiceAccountTokenFile is this process's own service-account token file;
	// the executor authenticates the caller by it.
	ServiceAccountTokenFile string
	// ControllerSource resolves the implementation this process hosts for one
	// declared extension controller (KOSD-C-20). This binary links none: a
	// declared controller stays unavailable until a first-party backend that
	// embeds this process supplies one, and its objects project Unknown
	// (KOSD-C-08). It is not a flag: an implementation is code, not
	// configuration.
	ControllerSource ControllerSource
	// CredentialAddress is the private mutual-TLS listen address of the
	// single-use channel credential entry (KOSD-C-112); empty serves none and
	// every credential request is refused.
	CredentialAddress string
	// CredentialCertFile and CredentialKeyFile are the serving certificate.
	CredentialCertFile string
	// CredentialKeyFile is the serving private key.
	CredentialKeyFile string
	// CredentialClientCAFile is the PEM bundle that signs approved backend
	// client certificates (KOSD-C-113).
	CredentialClientCAFile string
	// WindowVerificationAddress is the private mutual-TLS listen address of
	// the per-request window token check (KOSD-C-131); empty serves none.
	WindowVerificationAddress string
	// WindowVerificationCertFile and WindowVerificationKeyFile are the serving
	// certificate of the window token check.
	WindowVerificationCertFile string
	WindowVerificationKeyFile  string
	// WindowVerificationClientCAFile is the PEM bundle that signs approved
	// window-verification client certificates (KOSD-C-131).
	WindowVerificationClientCAFile string
	// ControllerRuntimeMode selects whether this control plane runs the
	// controller backends the installation registers (KOSD-C-106). The empty
	// default runs them; an external control plane sets it to
	// ControllerRuntimeExternal, where a declared controller reports
	// ControllerUnsupported instead of a backend this process cannot reach
	// (KOSD-C-110). It is not a flag: whether a deployment can host a workload
	// is a property of where the process runs.
	ControllerRuntimeMode string
	// ConsoleOrigin is the validated KOSD_CONSOLE_ORIGIN of this deployment
	// (KOSD-C-130, KOSD-C-137). Empty leaves it unconfigured and no new App
	// contribution can activate.
	ConsoleOrigin string
}

// ControllerRuntimeExternal tells the process that the installation's
// controller backends run outside this control plane, so no registration seam
// exists to read and every declared controller reports unsupported
// (KOSD-C-106, KOSD-C-110).
const ControllerRuntimeExternal = "external"

// ParseOptions reads the process arguments. The deployment manifest's container
// args are the same arguments, so a case can parse the manifest and start the
// process exactly as the cluster does.
func ParseOptions(args []string) (Options, error) {
	return parseOptions(args, serviceAccountNamespaceFile)
}

// parseOptions reads the process arguments, resolving the installation
// namespace from the pod's mounted ServiceAccount namespace when the deployment
// passes none. An installer that renders this process without a namespace flag
// still shares the namespace its control plane and its other identities run in.
func parseOptions(args []string, namespaceFile string) (Options, error) {
	options := Options{}
	flags := flag.NewFlagSet("kos-control-plane", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.StringVar(&options.Address, "address", defaultAddress, "HTTP listen address")
	flags.StringVar(&options.Namespace, "namespace", "", "namespace the installation keeps its own objects in; empty reads the pod's ServiceAccount namespace, then kos-system")
	flags.StringVar(&options.Kubeconfig, "kubeconfig", "", "path to the kubeconfig; empty uses the in-cluster configuration")
	flags.StringVar(&options.ManagedCredentialDir, "managed-credential-dir", "", "projected managed credential directory; empty derives it from the kubeconfig")
	flags.StringVar(&options.CredentialRecordsDir, "credential-records-dir", "", "directory holding access.json for the dedicated credential-record client")
	flags.StringVar(&options.DatabasePath, "database", DefaultDatabasePath, "path to the control-plane database")
	flags.StringVar(&options.PackagesPath, "packages", install.PackageDirectory, "directory extension packages are read from")
	flags.Int64Var(&options.MemoryLimit, "memory-limit", 0, "degradation threshold in bytes; zero selects the default")
	flags.StringVar(&options.TerminalExecutor, "terminal-executor", "", "terminal executor: empty leaves sessions unavailable, kubernetes executes Pod sessions")
	flags.StringVar(&options.CredentialAddress, "credential-address", "", "private mutual-TLS listen address of the channel credential entry; empty serves none")
	flags.StringVar(&options.CredentialCertFile, "credential-cert-file", "", "serving certificate of the channel credential entry")
	flags.StringVar(&options.CredentialKeyFile, "credential-key-file", "", "serving key of the channel credential entry")
	flags.StringVar(&options.CredentialClientCAFile, "credential-client-ca-file", "", "PEM bundle that signs approved controller client certificates")
	flags.StringVar(&options.WindowVerificationAddress, "window-verification-address", "", "private mutual-TLS listen address of the window token check; empty serves none")
	flags.StringVar(&options.WindowVerificationCertFile, "window-verification-cert-file", "", "serving certificate of the window token check")
	flags.StringVar(&options.WindowVerificationKeyFile, "window-verification-key-file", "", "serving key of the window token check")
	flags.StringVar(&options.WindowVerificationClientCAFile, "window-verification-client-ca-file", "", "PEM bundle that signs approved window-verification client certificates")
	flags.StringVar(&options.ControllerRuntimeMode, "controller-runtime", "", "controller runtime: empty runs installation-registered backends, external reports them unsupported")
	flags.BoolVar(&options.TerminalNodeIsolated, "terminal-node-isolated", false, "assert that root@node cannot read control-plane credentials; without it node sessions are refused")
	flags.StringVar(&options.BackupRoot, "backup-root", DefaultBackupRoot, "directory the backup worker reaches volume data under")
	flags.StringVar(&options.BackupImage, "backup-image", "", "digest-pinned backup component image a schedule job runs")
	flags.StringVar(&options.MigrationImage, "migration-image", "", "image that runs one migration step")
	flags.StringVar(&options.WebhookAddress, "webhook-address", "", "TLS listen address of the reference admission endpoint; empty serves none")
	flags.StringVar(&options.WebhookURL, "webhook-url", "", "address the running kernel calls for reference admission")
	flags.StringVar(&options.WebhookService, "webhook-service", "", "in-cluster reference admission service as namespace/name:port")
	flags.StringVar(&options.AuditLogPath, "audit-log", "", "running kernel audit log the reference gate reads for request terminal records")
	flags.StringVar(&options.ExtensionWriterURL, "extension-writer-url", "", "extension executor write endpoint; empty keeps extension writes on this process's identity (ADR-048)")
	flags.StringVar(&options.ServiceAccountTokenFile, "service-account-token-file", "/var/run/secrets/kubernetes.io/serviceaccount/token", "this process's service-account token file the executor authenticates the caller by")
	if err := flags.Parse(args); err != nil {
		return Options{}, fmt.Errorf("parse arguments: %w", err)
	}
	if options.Namespace == "" {
		options.Namespace = installationNamespaceFromFile(namespaceFile)
	}
	rawConsoleOrigin := os.Getenv(extension.ConsoleOriginEnv)
	if rawConsoleOrigin != "" {
		consoleOrigin, err := extension.ParseConsoleOrigin(rawConsoleOrigin)
		if err != nil {
			return Options{}, err
		}
		options.ConsoleOrigin = consoleOrigin
	}
	return options, nil
}

// installationNamespaceFromFile returns the namespace recorded in the mounted
// ServiceAccount namespace, falling back to api.SystemNamespace when the file
// is absent or blank (for example outside a pod).
func installationNamespaceFromFile(path string) string {
	content, err := os.ReadFile(path)
	if err != nil {
		return api.SystemNamespace
	}
	if namespace := strings.TrimSpace(string(content)); namespace != "" {
		return namespace
	}
	return api.SystemNamespace
}
