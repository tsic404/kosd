package app

import (
	"slices"
	"testing"
)

// TestMergeVolumeNames__KeepsSubmissionOrderAndAddsEachDeclaredNameOnce covers
// C-32's set semantics: the submitted names stay first and in order, the
// declared ones follow, and no name appears twice.
func TestMergeVolumeNames__KeepsSubmissionOrderAndAddsEachDeclaredNameOnce(t *testing.T) {
	cases := []struct {
		name      string
		declared  []string
		submitted []string
		want      []string
	}{
		{"declared default beside a submitted name", []string{"data"}, []string{"cache"}, []string{"cache", "data"}},
		{"a name both sides carry appears once", []string{"data"}, []string{"data"}, []string{"data"}},
		{"no declared names leaves the submission alone", nil, []string{"cache", "cache"}, []string{"cache", "cache"}},
		{"repeated declared names collapse", []string{"data", "data"}, nil, []string{"data"}},
		{"repeated submitted names collapse once defaults merge", []string{"logs"}, []string{"cache", "cache"}, []string{"cache", "logs"}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if got := MergeVolumeNames(test.declared, test.submitted); !slices.Equal(got, test.want) {
				t.Fatalf("MergeVolumeNames(%v, %v) = %v, want %v", test.declared, test.submitted, got, test.want)
			}
		})
	}
}
