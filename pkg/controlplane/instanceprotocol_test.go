package controlplane

import (
	"net/http"
	"testing"
)

// TestParseInstanceActionProtocolDistinguishesMissingFromInvalid covers
// APPSTORE-C-88: only a completely absent header is the legacy branch, while
// empty, unknown, differently-cased and repeated values are invalid.
func TestParseInstanceActionProtocolDistinguishesMissingFromInvalid(t *testing.T) {
	cases := []struct {
		name    string
		values  []string
		present bool
		valid   bool
	}{
		{name: "absent", values: nil, present: false, valid: false},
		{name: "exact", values: []string{InstanceActionProtocolV1}, present: true, valid: true},
		{name: "empty", values: []string{""}, present: true, valid: false},
		{name: "unknown", values: []string{"preview-confirm-v2"}, present: true, valid: false},
		{name: "case sensitive", values: []string{"Preview-Confirm-V1"}, present: true, valid: false},
		{name: "padded", values: []string{" " + InstanceActionProtocolV1}, present: true, valid: false},
		{name: "repeated same", values: []string{InstanceActionProtocolV1, InstanceActionProtocolV1}, present: true, valid: false},
		{name: "repeated different", values: []string{InstanceActionProtocolV1, "preview-confirm-v2"}, present: true, valid: false},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			got := ParseInstanceActionProtocol(testCase.values)
			if got.Present != testCase.present || got.Valid != testCase.valid {
				t.Fatalf("ParseInstanceActionProtocol(%q) = %+v, want present=%v valid=%v",
					testCase.values, got, testCase.present, testCase.valid)
			}
		})
	}
}

// TestFromRequestReadsEveryHeaderValue covers the same distinction through the
// HTTP request: Header.Add twice stays a repeated header even with the same
// protocol string.
func TestFromRequestReadsEveryHeaderValue(t *testing.T) {
	if got := FromRequest(&http.Request{Header: http.Header{}}); got.Present || got.Valid {
		t.Fatalf("request without header = %+v, want absent", got)
	}
	exact := &http.Request{Header: http.Header{}}
	exact.Header.Set(InstanceActionProtocolHeader, InstanceActionProtocolV1)
	if got := FromRequest(exact); !got.Present || !got.Valid {
		t.Fatalf("exact request = %+v, want present and valid", got)
	}
	repeated := &http.Request{Header: http.Header{}}
	repeated.Header.Add(InstanceActionProtocolHeader, InstanceActionProtocolV1)
	repeated.Header.Add(InstanceActionProtocolHeader, InstanceActionProtocolV1)
	if got := FromRequest(repeated); !got.Present || got.Valid {
		t.Fatalf("repeated request = %+v, want present and invalid", got)
	}
}
