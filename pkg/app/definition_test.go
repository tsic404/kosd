package app_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
)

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
