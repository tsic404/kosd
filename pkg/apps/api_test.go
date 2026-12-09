package apps

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/tsic404/kosd/pkg/controlplane"
)

// TestListEndpoint__RejectsARequestWithoutASession covers KOSD-TC-157 /
// KOSD-AC-72 with C-63: the application projection is a read of a signed-in
// session, so a request the identity middleware did not resolve is refused
// before the declarations are read.
func TestListEndpoint__RejectsARequestWithoutASession(t *testing.T) {
	handler := NewAPI(New(staticApps{installed()})).Handler()
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/v1/apps", nil))

	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusUnauthorized)
	}
	var answer struct {
		Error controlplane.Error `json:"error"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the refusal: %v", err)
	}
	if answer.Error.Code != controlplane.CodeUnauthenticated || !answer.Error.RequiresUserAction {
		t.Fatalf("refusal = %+v, want the unauthenticated answer", answer.Error)
	}
}
