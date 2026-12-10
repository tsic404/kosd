package app

import (
	"testing"

	"github.com/tsic404/kosd/api/v1beta1"
)

// TestMatchesVersion__AppliesEveryRangeOperator covers C-11's version syntax:
// the exact, comparison, tilde and caret forms decide the same way a provider
// registration and a requirement are compared.
func TestMatchesVersion__AppliesEveryRangeOperator(t *testing.T) {
	cases := []struct {
		version    string
		constraint string
		want       bool
	}{
		{"1.4.2", "", true},
		{"1.4.2", "*", true},
		{"1.4.2", "1.4.2", true},
		{"1.4.2", "1.4", false},
		{"1.4.2", "=1.4.2", true},
		{"1.4.2", ">=1.0", true},
		{"1.4.2", ">1.4.2", false},
		{"1.4.2", "<1.5", true},
		{"1.4.2", "<=1.4.1", false},
		{"1.4.2", "~1.4.2", true},
		{"1.5.0", "~1.4.2", false},
		{"1.4.2", "^1.4.2", true},
		{"2.0.0", "^1.4.2", false},
		{"0.2.9", "^0.2.3", true},
		{"0.3.0", "^0.2.3", false},
		{"2.0.0", ">=1.0,<3.0", true},
		{"3.0.0", ">=1.0,<3.0", false},
		{"v1.4.2-beta.1+build", ">=1.4", true},
	}
	for _, test := range cases {
		got, err := MatchesVersion(test.version, test.constraint)
		if err != nil {
			t.Fatalf("MatchesVersion(%q, %q): %v", test.version, test.constraint, err)
		}
		if got != test.want {
			t.Errorf("MatchesVersion(%q, %q) = %v, want %v", test.version, test.constraint, got, test.want)
		}
	}
}

// TestMatchesVersion__RefusesAVersionOrRangeItCannotOrder covers C-11's
// no-guess rule: an unparseable version or term is reported, never answered.
func TestMatchesVersion__RefusesAVersionOrRangeItCannotOrder(t *testing.T) {
	if _, err := MatchesVersion("banana", ">=1.0"); err == nil {
		t.Fatal("a version that cannot be ordered was accepted")
	}
	if _, err := MatchesVersion("1.0.0", ">=1.0,next"); err == nil {
		t.Fatal("a range term that cannot be parsed was accepted")
	}
}

// TestMergeRefs__KeepsOneReferencePerObject covers the baseline union: an object
// already listed is not listed twice, and the first sighting keeps its order.
func TestMergeRefs__KeepsOneReferencePerObject(t *testing.T) {
	first := v1beta1.ObjectRef{Version: "v1", Kind: "ConfigMap", Namespace: "apps", Name: "web"}
	second := v1beta1.ObjectRef{Version: "v1", Kind: "Service", Namespace: "apps", Name: "web"}
	merged := mergeRefs([]v1beta1.ObjectRef{first}, []v1beta1.ObjectRef{first, second})
	if len(merged) != 2 || merged[0] != first || merged[1] != second {
		t.Fatalf("merged = %v, want the two distinct objects in first-sighting order", merged)
	}
}
