package main

import (
	"strings"
	"testing"

	"github.com/tsic404/kosd/pkg/approval"
)

func TestRunAuthorizeReads__rejects_invalid_or_duplicate_approval_argument(t *testing.T) {
	cases := map[string][]string{
		"invalid json":  {"-shared-class-delete-approvals", "{"},
		"zero revision": {"-shared-class-delete-approvals", `{"revision":"0","entries":[]}`},
		"unknown flag":  {"-unknown-flag"},
		"missing value": {"-shared-class-delete-approvals"},
		"duplicate flag": {
			"-shared-class-delete-approvals", `{"revision":"1","entries":[]}`,
			"-shared-class-delete-approvals", `{"revision":"2","entries":[]}`,
		},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			err := runAuthorizeReads(args)
			if err == nil || !strings.Contains(err.Error(), approval.CodeInvalid) {
				t.Fatalf("error = %v, want %s", err, approval.CodeInvalid)
			}
		})
	}
}
