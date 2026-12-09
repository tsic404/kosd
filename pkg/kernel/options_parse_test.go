package kernel

import (
	"reflect"
	"strings"
	"testing"

	"github.com/tsic404/kosd/pkg/install"
)

// TestParseOptions__defaults_are_the_documented_deployment covers KOSD-TC-199
// (the release case starts this process): every option the deployment may omit
// keeps the documented default, so a manifest that passes no argument still
// opens the mounted database, reads the shipped package directory and serves
// the deployment address.
func TestParseOptions__defaults_are_the_documented_deployment(t *testing.T) {
	options, err := ParseOptions(nil)
	if err != nil {
		t.Fatalf("parse no arguments: %v", err)
	}
	cases := map[string]struct{ got, want string }{
		"address":                  {options.Address, defaultAddress},
		"database":                 {options.DatabasePath, install.DatabasePath},
		"packages":                 {options.PackagesPath, install.PackageDirectory},
		"token table directory":    {options.TokenTableDir, install.TokenTableDirectory},
		"backup root":              {options.BackupRoot, DefaultBackupRoot},
		"service account token":    {options.ServiceAccountTokenFile, "/var/run/secrets/kubernetes.io/serviceaccount/token"},
		"terminal executor":        {options.TerminalExecutor, ""},
		"controller runtime":       {options.ControllerRuntimeMode, ""},
		"webhook address":          {options.WebhookAddress, ""},
		"audit log":                {options.AuditLogPath, ""},
		"extension writer":         {options.ExtensionWriterURL, ""},
		"credential entry address": {options.CredentialAddress, ""},
	}
	for name, test := range cases {
		if test.got != test.want {
			t.Errorf("%s = %q, want the default %q", name, test.got, test.want)
		}
	}
	if options.MemoryLimit != 0 {
		t.Errorf("memory limit = %d, want 0 so the default threshold applies", options.MemoryLimit)
	}
	if options.TerminalNodeIsolated {
		t.Error("node isolation was asserted without the flag, which would let node sessions read control-plane credentials")
	}
}

// TestParseOptions__reads_every_flag_the_deployment_passes covers KOSD-TC-199's
// deployment assembly: a value passed as a container argument reaches the option
// the process reads, including the ones that must be explicit (the terminal
// executor, the audit log, the external controller runtime).
func TestParseOptions__reads_every_flag_the_deployment_passes(t *testing.T) {
	options, err := ParseOptions([]string{
		"-address=127.0.0.1:9090",
		"-kubeconfig=/etc/kos/kubeconfig",
		"-database=/var/lib/kosd/state/kos.db",
		"-packages=/var/lib/kosd/packages",
		"-token-table-dir=/var/lib/kosd/tokens",
		"-memory-limit=536870912",
		"-terminal-executor=kubernetes",
		"-terminal-node-isolated",
		"-backup-root=/srv/backup",
		"-backup-image=registry.example.test/kos-backup@sha256:abc",
		"-migration-image=registry.example.test/kos-migrate@sha256:def",
		"-webhook-address=:8443",
		"-webhook-url=https://kos.example.test",
		"-webhook-service=kos-system/kos-webhook:443",
		"-audit-log=/var/log/kubernetes/audit.log",
		"-extension-writer-url=http://executor.kos-system.svc:8080",
		"-service-account-token-file=/var/run/secrets/kosd/token",
		"-controller-runtime=external",
	})
	if err != nil {
		t.Fatalf("parse the deployment arguments: %v", err)
	}
	checks := map[string]struct{ got, want string }{
		"address":               {options.Address, "127.0.0.1:9090"},
		"kubeconfig":            {options.Kubeconfig, "/etc/kos/kubeconfig"},
		"database":              {options.DatabasePath, "/var/lib/kosd/state/kos.db"},
		"packages":              {options.PackagesPath, "/var/lib/kosd/packages"},
		"token table directory": {options.TokenTableDir, "/var/lib/kosd/tokens"},
		"terminal executor":     {options.TerminalExecutor, "kubernetes"},
		"backup root":           {options.BackupRoot, "/srv/backup"},
		"backup image":          {options.BackupImage, "registry.example.test/kos-backup@sha256:abc"},
		"migration image":       {options.MigrationImage, "registry.example.test/kos-migrate@sha256:def"},
		"webhook address":       {options.WebhookAddress, ":8443"},
		"webhook URL":           {options.WebhookURL, "https://kos.example.test"},
		"webhook service":       {options.WebhookService, "kos-system/kos-webhook:443"},
		"audit log":             {options.AuditLogPath, "/var/log/kubernetes/audit.log"},
		"extension writer":      {options.ExtensionWriterURL, "http://executor.kos-system.svc:8080"},
		"service account token": {options.ServiceAccountTokenFile, "/var/run/secrets/kosd/token"},
		"controller runtime":    {options.ControllerRuntimeMode, ControllerRuntimeExternal},
	}
	for name, test := range checks {
		if test.got != test.want {
			t.Errorf("%s = %q, want %q", name, test.got, test.want)
		}
	}
	if options.MemoryLimit != 536870912 {
		t.Errorf("memory limit = %d, want the declared 536870912", options.MemoryLimit)
	}
	if !options.TerminalNodeIsolated {
		t.Error("the node isolation assertion passed on the command line did not reach the option")
	}
}

// TestParseOptions__refuses_an_argument_it_does_not_define covers the deployment
// half of KOSD-TC-199: a misspelled or stale flag starts nothing rather than
// silently running with a default the manifest meant to override.
func TestParseOptions__refuses_an_unknown_argument(t *testing.T) {
	options, err := ParseOptions([]string{"-not-a-flag=value"})
	if err == nil {
		t.Fatal("an unknown flag was accepted")
	}
	if !strings.Contains(err.Error(), "parse arguments") {
		t.Fatalf("error = %v, want it to name the argument parse", err)
	}
	if !reflect.DeepEqual(options, Options{}) {
		t.Fatalf("a refused parse returned %+v, want the zero options", options)
	}
}

// TestParseOptions__refuses_a_malformed_value covers KOSD-TC-199's deployment
// entry point and the typed flags: a memory
// threshold the process cannot read is refused at the entry point rather than
// running with no degradation protection.
func TestParseOptions__refuses_a_malformed_value(t *testing.T) {
	_, err := ParseOptions([]string{"-memory-limit=half-a-gigabyte"})
	if err == nil || !strings.Contains(err.Error(), "memory-limit") {
		t.Fatalf("a non-numeric memory limit = %v, want the flag named", err)
	}
}
