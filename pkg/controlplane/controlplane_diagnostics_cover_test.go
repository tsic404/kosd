package controlplane

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/diagnostics"
)

// coverDiagnostics answers the evidence chain and the bundle from one fixed
// result or one fixed error (C-26).
type coverDiagnostics struct {
	chain  diagnostics.Chain
	bundle diagnostics.Bundle
	err    error
}

// Chain implements Diagnostics.
func (d coverDiagnostics) Chain(context.Context, string, string) (diagnostics.Chain, error) {
	if d.err != nil {
		return diagnostics.Chain{}, d.err
	}
	return d.chain, nil
}

// Bundle implements Diagnostics.
func (d coverDiagnostics) Bundle(context.Context, string, string) (diagnostics.Bundle, error) {
	if d.err != nil {
		return diagnostics.Bundle{}, d.err
	}
	return d.bundle, nil
}

// coverApplicationSource is the one stored application the diagnostics cases
// read.
func coverApplicationSource() *fakeSource {
	return &fakeSource{objects: []ObservedObject{{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": "shop", "namespace": "default", "uid": "app-1"},
		"spec":       map[string]any{"owner": "alice"},
	}}}}
}

// coverDiagnosticsServer serves one API whose diagnostics surface answers the
// given seam.
func coverDiagnosticsServer(t *testing.T, source ObjectSource, service Diagnostics, authorizer Authorizer, auditor Auditor) *httptest.Server {
	t.Helper()
	return tunedEventsServer(t, func(config *Config) {
		config.Source = source
		config.Authorizer = authorizer
		config.Auditor = auditor
		config.Diagnostics = service
	})
}

// callDiagnostics serves one request and returns the status and body.
func callDiagnostics(t *testing.T, server *httptest.Server, method, path string, body io.Reader) (int, http.Header, []byte) {
	t.Helper()
	request, err := http.NewRequest(method, server.URL+path, body)
	if err != nil {
		t.Fatalf("build the request: %v", err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("call %s: %v", path, err)
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read the answer: %v", err)
	}
	return response.StatusCode, response.Header, payload
}

// TestDiagnosticsChain__servesTheEvidenceChainOfAVisibleApplication covers
// C-26's read route: the assembled chain is returned as JSON, and a hidden or
// missing application is answered as absent.
func TestDiagnosticsChain__servesTheEvidenceChainOfAVisibleApplication(t *testing.T) {
	service := coverDiagnostics{chain: diagnostics.Chain{
		Application: diagnostics.ObjectRef{Kind: "Application", Namespace: "default", Name: "shop"},
	}}
	server := coverDiagnosticsServer(t, coverApplicationSource(), service, &eventAuthorizer{}, nil)
	status, _, payload := callDiagnostics(t, server, http.MethodGet, "/api/v1/diagnostics/default/shop", nil)
	if status != http.StatusOK {
		t.Fatalf("chain = %d %s, want 200", status, payload)
	}
	var chain diagnostics.Chain
	if err := json.Unmarshal(payload, &chain); err != nil {
		t.Fatalf("decode the chain: %v", err)
	}
	if chain.Application.Name != "shop" {
		t.Fatalf("chain application = %+v, want shop", chain.Application)
	}

	hidden := &eventAuthorizer{hidden: map[ObjectRef]bool{
		{Group: api.Group, Kind: "Application", Namespace: "default", Name: "shop"}: true,
	}}
	hiddenServer := coverDiagnosticsServer(t, coverApplicationSource(), service, hidden, nil)
	if status, _, payload := callDiagnostics(t, hiddenServer, http.MethodGet, "/api/v1/diagnostics/default/shop", nil); status != http.StatusNotFound {
		t.Fatalf("hidden chain = %d %s, want 404", status, payload)
	}

	emptySource := &fakeSource{}
	missingServer := coverDiagnosticsServer(t, emptySource, service, &eventAuthorizer{}, nil)
	if status, _, payload := callDiagnostics(t, missingServer, http.MethodGet, "/api/v1/diagnostics/default/shop", nil); status != http.StatusNotFound {
		t.Fatalf("missing application chain = %d %s, want 404", status, payload)
	}
}

// TestDiagnosticsRoutes__answerTheirFailureStates covers C-26's read failures:
// an unwired surface and an unreadable application are answered without a
// document, and a failing assembly names the read as the stage.
func TestDiagnosticsRoutes__answerTheirFailureStates(t *testing.T) {
	service := coverDiagnostics{bundle: diagnostics.Bundle{
		Application: diagnostics.ObjectRef{Kind: "Application", Namespace: "default", Name: "shop"},
	}}
	t.Run("unwired surface", func(t *testing.T) {
		server := coverDiagnosticsServer(t, coverApplicationSource(), nil, &eventAuthorizer{}, nil)
		if status, _, payload := callDiagnostics(t, server, http.MethodGet, "/api/v1/diagnostics/default/shop", nil); status != http.StatusNotFound {
			t.Fatalf("chain = %d %s, want 404", status, payload)
		}
		if status, _, payload := callDiagnostics(t, server, http.MethodGet, "/api/v1/diagnostics/default/shop/bundle", nil); status != http.StatusNotFound {
			t.Fatalf("bundle = %d %s, want 404", status, payload)
		}
	})
	t.Run("unreadable application", func(t *testing.T) {
		source := &fakeSource{getErr: errors.New("api down")}
		server := coverDiagnosticsServer(t, source, service, &eventAuthorizer{}, nil)
		if status, _, payload := callDiagnostics(t, server, http.MethodGet, "/api/v1/diagnostics/default/shop", nil); status != http.StatusInternalServerError {
			t.Fatalf("chain = %d %s, want 500", status, payload)
		}
	})
	t.Run("failing assembly", func(t *testing.T) {
		failing := coverDiagnostics{err: errors.New("assembly down")}
		server := coverDiagnosticsServer(t, coverApplicationSource(), failing, &eventAuthorizer{}, nil)
		for _, path := range []string{
			"/api/v1/diagnostics/default/shop",
			"/api/v1/diagnostics/default/shop/bundle",
		} {
			status, _, payload := callDiagnostics(t, server, http.MethodGet, path, nil)
			if status != http.StatusInternalServerError {
				t.Fatalf("%s = %d %s, want 500", path, status, payload)
			}
		}
		body, _ := json.Marshal(map[string]string{"namespace": "default", "name": "shop"})
		if status, _, payload := callDiagnostics(t, server, http.MethodPost, "/api/v1/diagnostics/bundles", bytes.NewReader(body)); status != http.StatusInternalServerError {
			t.Fatalf("export = %d %s, want 500", status, payload)
		}
	})
	t.Run("assembly reports the application missing", func(t *testing.T) {
		missing := coverDiagnostics{err: apierrors.NewNotFound(schema.GroupResource{Resource: "applications"}, "shop")}
		server := coverDiagnosticsServer(t, coverApplicationSource(), missing, &eventAuthorizer{}, nil)
		if status, _, payload := callDiagnostics(t, server, http.MethodGet, "/api/v1/diagnostics/default/shop/bundle", nil); status != http.StatusNotFound {
			t.Fatalf("bundle = %d %s, want 404", status, payload)
		}
	})
}

// TestDiagnosticsBundle__downloadsTheAssembledDocument covers C-26's read
// download and C-51's write export: both answer the same document, and the
// export leaves one audit record naming the application.
func TestDiagnosticsBundle__downloadsTheAssembledDocument(t *testing.T) {
	service := coverDiagnostics{bundle: diagnostics.Bundle{
		Application: diagnostics.ObjectRef{Kind: "Application", Namespace: "default", Name: "shop"},
	}}
	trail := &eventTrail{}
	server := coverDiagnosticsServer(t, coverApplicationSource(), service, &eventAuthorizer{}, trail)

	status, headers, payload := callDiagnostics(t, server, http.MethodGet, "/api/v1/diagnostics/default/shop/bundle", nil)
	if status != http.StatusOK {
		t.Fatalf("bundle = %d %s, want 200", status, payload)
	}
	if headers.Get("Content-Type") != "application/json" {
		t.Fatalf("content type = %q", headers.Get("Content-Type"))
	}
	if disposition := headers.Get("Content-Disposition"); !strings.Contains(disposition, "diagnostic-bundle-shop.json") {
		t.Fatalf("content disposition = %q, want the bundle filename", disposition)
	}
	if len(trail.records) != 0 {
		t.Fatalf("the read route audited %d records, want none", len(trail.records))
	}

	body, _ := json.Marshal(map[string]string{"namespace": "default", "name": "shop"})
	status, _, payload = callDiagnostics(t, server, http.MethodPost, "/api/v1/diagnostics/bundles", bytes.NewReader(body))
	if status != http.StatusOK {
		t.Fatalf("export = %d %s, want 200", status, payload)
	}
	if len(trail.records) != 1 || trail.records[0].Verb != "export" {
		t.Fatalf("audit records = %+v, want one export record", trail.records)
	}
}

// TestDiagnosticsExport__rejectsAMalformedRequest covers C-12's request shape:
// a body that is not JSON and a request naming only half the target are refused
// before the diagnostics service runs.
func TestDiagnosticsExport__rejectsAMalformedRequest(t *testing.T) {
	service := coverDiagnostics{bundle: diagnostics.Bundle{
		Application: diagnostics.ObjectRef{Kind: "Application", Namespace: "default", Name: "shop"},
	}}
	server := coverDiagnosticsServer(t, coverApplicationSource(), service, &eventAuthorizer{}, nil)
	if status, _, payload := callDiagnostics(t, server, http.MethodPost, "/api/v1/diagnostics/bundles", strings.NewReader("not-json")); status != http.StatusBadRequest {
		t.Fatalf("malformed export = %d %s, want 400", status, payload)
	}
	if status, _, payload := callDiagnostics(t, server, http.MethodPost, "/api/v1/diagnostics/bundles",
		strings.NewReader(`{"namespace":"default"}`)); status != http.StatusBadRequest {
		t.Fatalf("incomplete export = %d %s, want 400", status, payload)
	}
}
