package controlplane

import (
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/markers"
)

// TestDecodeObject__refusesAStateTheClassDoesNotAccept covers C-01 and C-03:
// a malformed apiVersion, another class's apiVersion, a namespace that
// disagrees with the path and an illegal name are each refused before decoding.
func TestDecodeObject__refusesAStateTheClassDoesNotAccept(t *testing.T) {
	applicationType := kernelTypeOf(t, "Application")
	cases := map[string]struct {
		object     ObjectType
		namespace  string
		mutate     func(map[string]any)
		wantStable string
	}{
		"malformed apiVersion": {
			object:     applicationType,
			namespace:  "default",
			mutate:     func(raw map[string]any) { raw["apiVersion"] = "v1beta1" },
			wantStable: CodeInvalidField,
		},
		"another class apiVersion": {
			object:     applicationType,
			namespace:  "default",
			mutate:     func(raw map[string]any) { raw["apiVersion"] = "other.example/v1" },
			wantStable: CodeInvalidField,
		},
		"namespace disagrees with the path": {
			object:    applicationType,
			namespace: "default",
			mutate: func(raw map[string]any) {
				raw["metadata"].(map[string]any)["namespace"] = "other"
			},
			wantStable: CodeInvalidField,
		},
		"illegal name": {
			object:    applicationType,
			namespace: "default",
			mutate: func(raw map[string]any) {
				raw["metadata"].(map[string]any)["name"] = "Bad_Name"
			},
			wantStable: CodeInvalidField,
		},
	}
	for name, testCase := range cases {
		t.Run(name, func(t *testing.T) {
			raw := applicationManifest(testCase.mutate)
			_, failure := decodeObject(testCase.object, testCase.namespace, raw)
			if failure == nil || failure.Code != testCase.wantStable {
				t.Fatalf("failure = %v, want %s", failure, testCase.wantStable)
			}
		})
	}
}

// TestDecodeObject__reportsAKindOutsideTheTypedModel covers C-01: a kernel
// group kind the scheme cannot resolve is an internal failure, never a silent
// extension object.
func TestDecodeObject__reportsAKindOutsideTheTypedModel(t *testing.T) {
	unknown := kernelTypeOf(t, "Application")
	unknown.Kind = "Mystery"
	unknown.Resource = "mysteries"
	raw := map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Mystery",
		"metadata":   map[string]any{"name": "thing", "namespace": "default"},
	}
	_, failure := decodeObject(unknown, "default", raw)
	if failure == nil || failure.Code != CodeInternal {
		t.Fatalf("failure = %v, want the internal answer", failure)
	}
}

// TestDecodeStrict__refusesFieldsTheModelDoesNotDefine covers C-01: a manifest
// that cannot be encoded and a field of the wrong type are refused with their
// own message.
func TestDecodeStrict__refusesFieldsTheModelDoesNotDefine(t *testing.T) {
	applicationType := kernelTypeOf(t, "Application")

	unencodable := applicationManifest(nil)
	unencodable["spec"] = map[string]any{"config": make(chan int)}
	if _, failure := decodeObject(applicationType, "default", unencodable); failure == nil || failure.Code != CodeInvalidRequest {
		t.Fatalf("unencodable manifest = %v, want the invalid-request refusal", failure)
	}

	wrongType := applicationManifest(func(raw map[string]any) {
		raw["spec"] = map[string]any{"replicas": "many"}
	})
	if _, failure := decodeObject(applicationType, "default", wrongType); failure == nil || failure.Code != CodeInvalidField {
		t.Fatalf("wrong-typed field = %v, want the invalid-field refusal", failure)
	}
}

// TestCheckStoredAttribution__refusesMarkersThatEscapeC02 covers C-02: a body
// whose own markers conflict, and one whose stored counterpart cannot be
// attributed, are both refused before the write.
func TestCheckStoredAttribution__refusesMarkersThatEscapeC02(t *testing.T) {
	conflicting := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"labels": map[string]any{
			markers.ManagedBy:      "kosd",
			markers.AdoptionReason: "imported",
		}},
	}}
	if failure := checkStoredAttribution(conflicting, map[string]any{}); failure == nil || failure.Code != CodeInvalidField {
		t.Fatalf("conflicting body markers = %v, want the marker refusal", failure)
	}

	clean := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"labels": map[string]any{markers.ManagedBy: "kosd"}},
	}}
	unstorable := map[string]any{"metadata": map[string]any{"labels": map[string]any{
		markers.AdoptedBy:      "kosd",
		markers.AdoptionReason: "imported",
		markers.ManagedBy:      "kosd",
	}}}
	if failure := checkStoredAttribution(clean, unstorable); failure == nil || failure.Code != CodeInvalidField {
		t.Fatalf("unattributable stored markers = %v, want the marker refusal", failure)
	}
}

// TestEmptyValue__reportsOnlyEmptyContainers covers the write-path helper that
// decides whether a submitted status container counts as set.
func TestEmptyValue__reportsOnlyEmptyContainers(t *testing.T) {
	cases := []struct {
		value any
		want  bool
	}{
		{nil, true},
		{map[string]any{}, true},
		{[]any{}, true},
		{map[string]any{"phase": "Running"}, false},
		{[]any{"one"}, false},
		{"text", false},
	}
	for _, testCase := range cases {
		if got := emptyValue(testCase.value); got != testCase.want {
			t.Fatalf("emptyValue(%v) = %v, want %v", testCase.value, got, testCase.want)
		}
	}
}
