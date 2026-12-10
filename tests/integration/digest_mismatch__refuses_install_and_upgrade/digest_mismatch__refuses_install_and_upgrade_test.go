// Package digest_mismatch verifies KOSD-AC-68: a package whose UI asset bytes no
// longer match the digest the request names is refused on install and on
// upgrade, the installed version and its entry stay as they were, and no
// partial asset set or half-upgraded application appears (KOSD-C-17, KOSD-C-73).
package digest_mismatch

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/tests/integration/harness"
)

const (
	component   = "app-one"
	extensionID = "thirdparty.app"
	appID       = "shop"
	iconPath    = "assets/icon.svg"
	entry       = "https://shop.thirdparty.example/index.html"
)

// declaration is the window application package; version changes between the
// installed package and the upgrade target.
func declaration(version string) extension.Declaration {
	return extension.Declaration{
		Identifier:       extensionID,
		Version:          version,
		FrameworkVersion: ">=1.0 <2.0",
		Contributions: extension.Contributions{
			Apps: []extension.App{{
				ID: appID, Name: "商店", Version: version,
				Icon: iconPath, Entry: entry,
				Window: extension.AppWindow{
					Width: 1200, Height: 800, MinWidth: 960, MinHeight: 640,
					Resizable: true, Mode: extension.AppWindowSingle, DefaultState: extension.AppStateNormal,
				},
				Permissions: []string{},
			}},
		},
	}
}

// TestDigestMismatch__refuses_install_and_upgrade installs v1, then presents the
// same package with changed asset bytes under v1's digest for a second install
// and for an upgrade. Both attempts are refused naming the digest; the running
// application keeps v1 and its entry.
func TestDigestMismatch__refuses_install_and_upgrade(t *testing.T) {
	cluster := harness.Start(t)
	shell := cluster.StartShell(t)
	owner := shell.SignInOwner(t, "owner", "owner-password")
	artifacts := extension.MemoryArtifacts{}

	v1, digestV1, err := extension.Pack(declaration("1.0.0"), []extension.Asset{{
		Path: iconPath, Content: []byte("<svg>v1</svg>"),
	}})
	if err != nil {
		t.Fatalf("pack v1: %v", err)
	}
	artifacts["test://app-one"] = v1
	cluster.Create(t, &unstructured.Unstructured{Object: harness.Component(component, "test://app-one", digestV1)})
	installed := cluster.ExtensionState(t, artifacts)
	shell.Use(installed)
	result, found := installed.Component(component)
	if !found || result.Phase != extension.PhaseReady {
		t.Fatalf("installed component = %+v (found %v), want ready", result, found)
	}
	installedApp := onlyApp(t, shell, owner)

	// The bytes change but the request keeps v1's digest. It is a fresh install
	// request over a package that cannot be trusted.
	tampered, digestTampered, err := extension.Pack(declaration("1.0.1"), []extension.Asset{{
		Path: iconPath, Content: []byte("<svg>v2</svg>"),
	}})
	if err != nil {
		t.Fatalf("pack the changed package: %v", err)
	}
	if digestTampered == digestV1 {
		t.Fatal("changing the asset did not change the package digest")
	}
	artifacts["test://tampered"] = tampered
	cluster.Create(t, &unstructured.Unstructured{Object: harness.Component("app-tampered", "test://tampered", digestV1)})
	afterInstall := cluster.ExtensionState(t, artifacts)
	refused, found := afterInstall.Component("app-tampered")
	if !found || refused.Phase != extension.PhaseUnavailable || refused.Reason != extension.ReasonDigestMismatch {
		t.Fatalf("tampered install = %+v (found %v), want unavailable on a digest mismatch", refused, found)
	}
	if !strings.Contains(refused.Message, digestV1) || !strings.Contains(refused.Message, digestTampered) {
		t.Fatalf("digest message = %q, want both the named and the carried digest", refused.Message)
	}
	shell.Use(afterInstall)
	if apps := listApps(t, shell, owner); len(apps) != 1 {
		t.Fatalf("applications after the refused install = %v, want only the installed v1", apps)
	}

	// The upgrade path judges the same bytes before applying anything: the
	// preflight is blocked and the installed package is untouched.
	installer := cluster.ExtensionInstaller(artifacts)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	preflight, err := installer.UpgradePreflight(ctx, []extension.UpgradeTarget{{
		Component: component, Reference: "test://tampered", Digest: digestV1,
	}})
	if err != nil {
		t.Fatalf("upgrade preflight: %v", err)
	}
	if !preflight.IsBlocked {
		t.Fatalf("upgrade preflight = %+v, want the digest mismatch to block it", preflight)
	}
	problems := strings.Join(preflight.Components[0].Problems, "; ")
	if !strings.Contains(problems, digestV1) || !strings.Contains(problems, digestTampered) {
		t.Fatalf("upgrade problems = %q, want both digests", problems)
	}

	// No half-upgrade: the component, its version, digest and entry are the
	// same objects the window already runs.
	settled := cluster.ExtensionState(t, artifacts)
	result, found = settled.Component(component)
	if !found || result.Phase != extension.PhaseReady || result.Digest != digestV1 || result.Version != "1.0.0" {
		t.Fatalf("component after the refused upgrade = %+v (found %v), want the installed v1", result, found)
	}
	shell.Use(settled)
	current := onlyApp(t, shell, owner)
	if current.entry != installedApp.entry || current.version != installedApp.version || current.digest != installedApp.digest {
		t.Fatalf("application after the refused upgrade = %+v, want %+v", current, installedApp)
	}
}

// servedApp is the observable part of one served application.
type servedApp struct {
	version string
	entry   string
	digest  string
}

// onlyApp reads the single application the shell serves.
func onlyApp(t *testing.T, shell *harness.Shell, token string) servedApp {
	t.Helper()
	apps := listApps(t, shell, token)
	if len(apps) != 1 {
		t.Fatalf("applications = %v, want exactly one", apps)
	}
	manifest, ok := apps[0]["manifest"].(map[string]any)
	if !ok {
		t.Fatalf("application has no manifest: %v", apps[0])
	}
	return servedApp{
		version: harness.String(manifest, "version"),
		entry:   harness.String(manifest, "entry"),
		digest:  harness.String(apps[0], "digest"),
	}
}

// listApps reads the application projection.
func listApps(t *testing.T, shell *harness.Shell, token string) []map[string]any {
	t.Helper()
	status, body := shell.Call(t, http.MethodGet, "/api/v1/apps", nil, token)
	if status != http.StatusOK {
		t.Fatalf("list applications = %d %v", status, body)
	}
	return harness.Items(t, body)
}
