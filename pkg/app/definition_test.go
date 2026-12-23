package app_test

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
)

// definitionWithPermissions builds one definition carrying a permission set and
// its matching digest.
func definitionWithPermissions(t *testing.T, permissions []string) v1beta1.ApplicationDefinitionSpec {
	t.Helper()
	spec := v1beta1.ApplicationDefinitionSpec{
		Package:     v1beta1.PackageIdentity{Version: "1.0.0"},
		Template:    "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {{ .Name }}\n",
		Permissions: permissions,
	}
	digest, err := app.DefinitionDigest(spec)
	if err != nil {
		t.Fatalf("digest: %v", err)
	}
	spec.Package.Digest = digest
	return spec
}

// TestValidateDefinitionAcceptsTheFixedPermissions pins KOSD-C-75 and
// KOSD-C-73:50: the catalogue definition accepts the five wire names and only
// the five.
func TestValidateDefinitionAcceptsTheFixedPermissions(t *testing.T) {
	fixed := []string{"notifications", "clipboard-read", "clipboard-write", "file-picker", "external-link"}
	for _, permission := range fixed {
		spec := definitionWithPermissions(t, []string{permission})
		if err := app.ValidateDefinition(spec); err != nil {
			t.Errorf("permission %q was refused: %v", permission, err)
		}
	}
	if err := app.ValidateDefinition(definitionWithPermissions(t, fixed)); err != nil {
		t.Fatalf("the complete fixed permission set was refused: %v", err)
	}
}

// TestValidateDefinitionRejectsPermissionsOutsideTheFixedSet pins KOSD-C-73:17
// and APPSTORE-C-77: an empty, translated, old-spelling or unknown member makes
// the declaration invalid and names the value and its position.
func TestValidateDefinitionRejectsPermissionsOutsideTheFixedSet(t *testing.T) {
	cases := []struct {
		name  string
		value string
	}{
		{"empty", ""},
		{"chinese", "通知"},
		{"old spelling", "file-selection"},
		{"unknown", "camera"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			spec := definitionWithPermissions(t, []string{"notifications", testCase.value})
			err := app.ValidateDefinition(spec)
			var invalid *app.InvalidPackage
			if !errors.As(err, &invalid) {
				t.Fatalf("error %v is not an InvalidPackage", err)
			}
			if !strings.Contains(err.Error(), "spec.permissions[1]") ||
				!strings.Contains(err.Error(), strconv.Quote(testCase.value)) {
				t.Fatalf("error = %q, want the position and value named", err)
			}
		})
	}
}

// TestValidateDefinitionRejectsADuplicatePermission pins APPSTORE-C-77's set
// rule: a permission name may be declared only once and the refusal names it.
func TestValidateDefinitionRejectsADuplicatePermission(t *testing.T) {
	spec := v1beta1.ApplicationDefinitionSpec{
		Package:     v1beta1.PackageIdentity{Version: "1.0.0"},
		Template:    "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {{ .Name }}\n",
		Permissions: []string{"notifications", "clipboard-read"},
	}
	digest, err := app.DefinitionDigest(spec)
	if err != nil {
		t.Fatalf("digest: %v", err)
	}
	spec.Package.Digest = digest
	if err := app.ValidateDefinition(spec); err != nil {
		t.Fatalf("a distinct permission declaration was rejected: %v", err)
	}

	spec.Permissions = []string{"notifications", "clipboard-read", "notifications"}
	digest, err = app.DefinitionDigest(spec)
	if err != nil {
		t.Fatalf("digest: %v", err)
	}
	spec.Package.Digest = digest
	err = app.ValidateDefinition(spec)
	var invalid *app.InvalidPackage
	if !errors.As(err, &invalid) {
		t.Fatalf("error %v is not an InvalidPackage", err)
	}
	if !strings.Contains(err.Error(), "notifications") || !strings.Contains(err.Error(), "twice") {
		t.Fatalf("error = %q, want the repeated permission named", err)
	}
}

// TestDefinitionDigestKeepsOmittedPermissionsOffTheWire pins APPSTORE-C-77's
// digest invariant: an omitted declaration adds no bytes, so definitions pinned
// before the field existed keep their digest.
func TestDefinitionDigestKeepsOmittedPermissionsOffTheWire(t *testing.T) {
	spec := v1beta1.ApplicationDefinitionSpec{
		Package:  v1beta1.PackageIdentity{Version: "1.0.0"},
		Template: "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {{ .Name }}\n",
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	const wantRaw = `{"package":{"version":"1.0.0"},"template":"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {{ .Name }}\n"}`
	if string(raw) != wantRaw {
		t.Fatalf("spec bytes = %s, want %s", raw, wantRaw)
	}
	digest, err := app.DefinitionDigest(spec)
	if err != nil {
		t.Fatalf("digest: %v", err)
	}
	if digest != "sha256:32342bc16fb23d846f6a5bc44fdeb38a5df617cfc97ab55a65ddd72f9277baca" {
		t.Fatalf("digest = %s, want the pinned digest for an undeclared definition", digest)
	}

	spec.Permissions = []string{"notifications"}
	declared, err := app.DefinitionDigest(spec)
	if err != nil {
		t.Fatalf("digest with permissions: %v", err)
	}
	if declared == digest {
		t.Fatal("the digest did not cover the declared permissions")
	}
}
