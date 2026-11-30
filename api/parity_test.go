package api_test

import (
	"reflect"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/abi"
)

func TestBothVersionsShareOneStructure(t *testing.T) {
	scheme := api.Scheme()
	for _, kind := range api.Kinds() {
		t.Run(kind, func(t *testing.T) {
			alpha := zeroType(t, scheme, "v1alpha1", kind)
			beta := zeroType(t, scheme, "v1beta1", kind)
			if err := abi.CheckTypeParity(alpha, beta); err != nil {
				t.Fatalf("C-16 violation: %v", err)
			}
		})
	}
}

func TestCheckTypeParityRejectsFieldDrift(t *testing.T) {
	alpha := reflect.TypeOf(v1beta1.ApplicationSpec{})
	tests := []struct {
		name    string
		beta    reflect.Type
		wantErr string
	}{
		{
			name:    "field name",
			beta:    reflect.StructOf(renameField(structFields(alpha), "Visibility", "Visible")),
			wantErr: "missing from",
		},
		{
			name:    "field type",
			beta:    reflect.StructOf(changeFieldType(structFields(alpha), "Replicas", reflect.TypeOf(int32(0)))),
			wantErr: "kind ptr vs int32",
		},
		{
			name:    "field optionality",
			beta:    reflect.StructOf(dropOmitEmpty(structFields(alpha), "Owner")),
			wantErr: "optional true vs false",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := abi.CheckTypeParity(alpha, test.beta)
			if err == nil {
				t.Fatalf("CheckTypeParity() = nil, want a %s violation", test.name)
			}
			if !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("CheckTypeParity() = %v, want %q", err, test.wantErr)
			}
		})
	}
}

func structFields(structType reflect.Type) []reflect.StructField {
	fields := make([]reflect.StructField, 0, structType.NumField())
	for index := range structType.NumField() {
		fields = append(fields, structType.Field(index))
	}
	return fields
}

func renameField(fields []reflect.StructField, from, to string) []reflect.StructField {
	patched := make([]reflect.StructField, len(fields))
	copy(patched, fields)
	for index := range patched {
		if patched[index].Name == from {
			patched[index].Name = to
		}
	}
	return patched
}

func changeFieldType(fields []reflect.StructField, name string, fieldType reflect.Type) []reflect.StructField {
	patched := make([]reflect.StructField, len(fields))
	copy(patched, fields)
	for index := range patched {
		if patched[index].Name == name {
			patched[index].Type = fieldType
		}
	}
	return patched
}

func dropOmitEmpty(fields []reflect.StructField, name string) []reflect.StructField {
	patched := make([]reflect.StructField, len(fields))
	copy(patched, fields)
	for index := range patched {
		if patched[index].Name == name {
			patched[index].Tag = reflect.StructTag(`json:"owner"`)
		}
	}
	return patched
}

// zeroType resolves a registered kind to its Go struct type.
func zeroType(t *testing.T, scheme *runtime.Scheme, version, kind string) reflect.Type {
	t.Helper()
	object, err := scheme.New(schema.GroupVersionKind{Group: api.Group, Version: version, Kind: kind})
	if err != nil {
		t.Fatalf("resolve %s %s: %v", version, kind, err)
	}
	return reflect.TypeOf(object).Elem()
}
