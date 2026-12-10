package api_test

import (
	"reflect"
	"testing"

	"github.com/tsic404/kosd/api"
)

// contractResourceNames is the resource every kernel kind is served under,
// spelled out rather than derived so a wrong plural cannot pass by agreeing
// with itself.
var contractResourceNames = map[string]string{
	"Application":           "applications",
	"ApplicationDefinition": "applicationdefinitions",
	"BackupPolicy":          "backuppolicies",
	"Endpoint":              "endpoints",
	"NodeDevice":            "nodedevices",
	"Provider":              "providers",
	"RestoreJob":            "restorejobs",
	"SystemComponent":       "systemcomponents",
	"Volume":                "volumes",
	"VolumeMigration":       "volumemigrations",
}

// contractStatusKinds are the eight kinds C-07 gives a status writer; the
// definition and the node inventory carry none.
var contractStatusKinds = []string{
	"Application",
	"BackupPolicy",
	"Endpoint",
	"Provider",
	"RestoreJob",
	"SystemComponent",
	"Volume",
	"VolumeMigration",
}

// TestHasStatus__MatchesTheConditionBearingKinds pins C-07: exactly the kinds
// with a status writer carry Reconciled conditions, and a kind outside the
// model reports neither.
// KOSD-TC-153.
func TestHasStatus__MatchesTheConditionBearingKinds(t *testing.T) {
	withStatus := make(map[string]bool, len(contractStatusKinds))
	for _, kind := range contractStatusKinds {
		withStatus[kind] = true
	}
	for _, kind := range contractKinds {
		has, ok := api.HasStatus(kind)
		if !ok {
			t.Fatalf("HasStatus(%q) reported no kind", kind)
		}
		if has != withStatus[kind] {
			t.Errorf("HasStatus(%q) = %t, want %t (C-07)", kind, has, withStatus[kind])
		}
	}
	if has, ok := api.HasStatus("ExtensionSchema"); ok || has {
		t.Fatalf("HasStatus of a non-kernel kind = %t, %t; want false, false", has, ok)
	}
}

// TestResourceName__ServesEveryKernelKindUnderItsDeclaredPlural pins the kind to
// resource binding the page and record readers resolve kernel references
// through, and reports an unknown kind instead of guessing a plural.
// KOSD-TC-155.
func TestResourceName__ServesEveryKernelKindUnderItsDeclaredPlural(t *testing.T) {
	for _, kind := range contractKinds {
		name, ok := api.ResourceName(kind)
		if !ok {
			t.Fatalf("ResourceName(%q) reported no resource", kind)
		}
		if want := contractResourceNames[kind]; name != want {
			t.Errorf("ResourceName(%q) = %q, want %q", kind, name, want)
		}
	}
	if _, ok := api.ResourceName("ApplicationDefinitionList"); ok {
		t.Fatal("a List type resolved to a served resource")
	}
	if _, ok := api.ResourceName(""); ok {
		t.Fatal("the empty kind resolved to a served resource")
	}
	if got := len(contractResourceNames); got != len(contractKinds) {
		t.Fatalf("the resource table covers %d kinds, the contract names %d", got, len(contractKinds))
	}
	if !reflect.DeepEqual(api.Kinds(), contractKinds) {
		t.Fatalf("api.Kinds() = %v, want the contract kinds", api.Kinds())
	}
}
