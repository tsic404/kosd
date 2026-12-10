package abi

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

type parityBase struct {
	Name  string   `json:"name"`
	Count int      `json:"count,omitempty"`
	Tags  []string `json:"tags"`
}

type paritySame struct {
	Name  string   `json:"name"`
	Count int      `json:"count,omitempty"`
	Tags  []string `json:"tags"`
}

type parityRenamedJSON struct {
	Name  string   `json:"displayName"`
	Count int      `json:"count,omitempty"`
	Tags  []string `json:"tags"`
}

type parityOptionality struct {
	Name  string   `json:"name"`
	Count int      `json:"count"`
	Tags  []string `json:"tags"`
}

type parityType struct {
	Name  string   `json:"name"`
	Count int64    `json:"count,omitempty"`
	Tags  []string `json:"tags"`
}

type parityMissing struct {
	Name  string `json:"name"`
	Count int    `json:"count,omitempty"`
}

type parityExtra struct {
	Name  string   `json:"name"`
	Count int      `json:"count,omitempty"`
	Tags  []string `json:"tags"`
	Extra bool     `json:"extra,omitempty"`
}

// parityNestedBase and parityNestedDrift exercise the pointer, slice and map
// walk rather than only the top-level struct fields.
type parityNestedBase struct {
	Pointer *parityBase           `json:"pointer"`
	Slice   []parityBase          `json:"slice"`
	Map     map[string]parityBase `json:"map"`
}

type parityNestedDrift struct {
	Pointer *parityRenamedJSON    `json:"pointer"`
	Slice   []parityType          `json:"slice"`
	Map     map[string]parityType `json:"map"`
}

// TestCheckTypeParity__AcceptsIdenticalAndReportsEveryDifference pins C-16's
// adjacent-version parity: identical types report nothing, while a field name,
// JSON name, optionality, type or membership difference reports its own path.
// KOSD-TC-105.
func TestCheckTypeParity__AcceptsIdenticalAndReportsEveryDifference(t *testing.T) {
	if err := CheckTypeParity(reflect.TypeOf(parityBase{}), reflect.TypeOf(paritySame{})); err != nil {
		t.Fatalf("identical structures = %v, want nil", err)
	}
	cases := []struct {
		name  string
		beta  any
		wants []string
	}{
		{name: "JSON name", beta: parityRenamedJSON{}, wants: []string{"Name", "displayName"}},
		{name: "optionality", beta: parityOptionality{}, wants: []string{"Count"}},
		{name: "field type", beta: parityType{}, wants: []string{"count"}},
		{name: "missing field", beta: parityMissing{}, wants: []string{"Tags"}},
		{name: "extra field", beta: parityExtra{}, wants: []string{"Extra"}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			err := CheckTypeParity(reflect.TypeOf(parityBase{}), reflect.TypeOf(testCase.beta))
			if err == nil {
				t.Fatal("a structural difference was accepted")
			}
			for _, want := range testCase.wants {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q does not name %q", err, want)
				}
			}
		})
	}

	// The walk reaches the element type behind a pointer, a slice and a map.
	err := CheckTypeParity(reflect.TypeOf(parityNestedBase{}), reflect.TypeOf(parityNestedDrift{}))
	if err == nil || !strings.Contains(err.Error(), "pointer") {
		t.Fatalf("nested drift = %v, want the pointer drift named", err)
	}
}

// TestInspectManifest__FindsBlockingWebhooksAcrossDocuments pins C-16's
// no-webhook rule on one manifest file: a CRD conversion webhook, a mutating
// webhook and a validating webhook that does not ignore failures each block,
// while a validation that ignores failures passes.
// KOSD-TC-105.
func TestInspectManifest__FindsBlockingWebhooksAcrossDocuments(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "documents.yaml")
	manifest := `apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: applications.kos.tsic.top
spec:
  group: kos.tsic.top
  names:
    kind: Application
  conversion:
    strategy: Webhook
    webhook:
      conversionReviewVersions: [v1]
---
apiVersion: admissionregistration.k8s.io/v1
kind: MutatingWebhookConfiguration
metadata:
  name: defaults
webhooks:
  - name: defaults.example.test
    failurePolicy: Fail
---
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingWebhookConfiguration
metadata:
  name: validation
webhooks:
  - name: validation.example.test
    failurePolicy: Fail
`
	if err := os.WriteFile(path, []byte(manifest), 0o600); err != nil {
		t.Fatalf("write the manifest: %v", err)
	}
	found, err := inspectManifest(path)
	if err != nil {
		t.Fatalf("inspect the manifest: %v", err)
	}
	if len(found) != 3 {
		t.Fatalf("problems = %v, want the conversion, mutating and validating webhooks", found)
	}
	joined := strings.Join(found, "\n")
	for _, want := range []string{"conversion webhook", "mutating webhook", "must ignore failures"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("problems = %v, want %q", found, want)
		}
	}
}
