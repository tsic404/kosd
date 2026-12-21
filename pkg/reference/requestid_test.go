package reference

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestAuditTerminal__matches_the_audit_id_header covers KOSD-C-101 /
// KOSD-C-141: the storage request is identified by the audit event's top-level
// auditID, which carries the Audit-ID header the request was sent with, even
// without an admission annotation.
func TestAuditTerminal__matches_the_audit_id_header(t *testing.T) {
	event := func(auditID string, code int) string {
		line, err := json.Marshal(map[string]any{
			"auditID":        auditID,
			"stage":          "ResponseComplete",
			"responseStatus": map[string]any{"code": code},
		})
		if err != nil {
			t.Fatalf("encode the audit event: %v", err)
		}
		return string(line)
	}
	path := auditLog(t, event("other-request", http.StatusOK), event("storage-key-1", http.StatusConflict))
	outcome, known, err := (AuditTerminal{Path: path}).Outcome(context.Background(), "storage-key-1")
	if err != nil {
		t.Fatalf("read the audit terminal: %v", err)
	}
	if !known || !outcome.Rejected {
		t.Fatalf("terminal = %+v known=%v, want a rejected terminal", outcome, known)
	}

	path = auditLog(t, event("storage-key-1", http.StatusCreated))
	outcome, known, err = (AuditTerminal{Path: path}).Outcome(context.Background(), "storage-key-1")
	if err != nil {
		t.Fatalf("read the committed terminal: %v", err)
	}
	if !known || !outcome.Committed {
		t.Fatalf("terminal = %+v known=%v, want a committed terminal", outcome, known)
	}
}

// TestAuditTerminal__ignores_a_read_without_the_request_identifier covers
// KOSD-C-101 / KOSD-C-141: an uncorrelated successful request (such as a read
// the confirmation performs) carries no storage-key audit ID, so its terminal
// record cannot be attributed to the receipt's write.
func TestAuditTerminal__ignores_a_read_without_the_request_identifier(t *testing.T) {
	read, err := json.Marshal(map[string]any{
		"stage":          "ResponseComplete",
		"responseStatus": map[string]any{"code": http.StatusOK},
	})
	if err != nil {
		t.Fatalf("encode the read audit event: %v", err)
	}
	path := auditLog(t, string(read))
	if _, known, err := (AuditTerminal{Path: path}).Outcome(context.Background(), "storage-key-1"); err != nil || known {
		t.Fatalf("terminal from an uncorrelated read: known=%v err=%v, want unknown", known, err)
	}
}

// TestWrapTransport__sends_the_request_identifier_only_when_set covers
// KOSD-C-101 / KOSD-C-141: a confirmation's storage call carries its key as
// the kernel's Audit-ID header, while unrelated requests carry none.
func TestWrapTransport__sends_the_request_identifier_only_when_set(t *testing.T) {
	seen := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		seen <- request.Header.Get(AuditIDHeader)
		writer.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := &http.Client{Transport: WrapTransport(http.DefaultTransport)}
	request, err := http.NewRequest(http.MethodPost, server.URL, nil)
	if err != nil {
		t.Fatalf("build the request: %v", err)
	}
	response, err := client.Do(request.WithContext(WithRequestID(context.Background(), "storage-key-1")))
	if err != nil {
		t.Fatalf("send the correlated request: %v", err)
	}
	response.Body.Close()
	if got := <-seen; got != "storage-key-1" {
		t.Fatalf("Audit-ID header = %q, want storage-key-1", got)
	}

	plain, err := http.NewRequest(http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatalf("build the uncorrelated request: %v", err)
	}
	response, err = client.Do(plain)
	if err != nil {
		t.Fatalf("send the uncorrelated request: %v", err)
	}
	response.Body.Close()
	if got := <-seen; got != "" {
		t.Fatalf("Audit-ID header without a context identifier = %q, want empty", got)
	}
}
