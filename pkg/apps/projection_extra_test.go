package apps

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/tsic404/kosd/pkg/identity"
)

// TestAppsEndpoint__ServesTheInstalledSetToASignedInSession pins KOSD-C-18 and
// KOSD-C-73 at the projection's own surface: a request the identity middleware
// resolved reads the installed applications with their manifest, and the answer
// is a JSON body rather than the refusal path.
// KOSD-TC-156, KOSD-TC-159.
func TestAppsEndpoint__ServesTheInstalledSetToASignedInSession(t *testing.T) {
	ctx := context.Background()
	store, err := identity.Open(ctx, identity.OpenOptions{Path: filepath.Join(t.TempDir(), "kos.db")})
	if err != nil {
		t.Fatalf("open the control-plane database: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	accounts := identity.New(store, identity.Config{})
	bootstrap, err := accounts.BootstrapOwner(ctx, "owner")
	if err != nil {
		t.Fatalf("bootstrap the first owner: %v", err)
	}
	first, err := accounts.Login(ctx, "owner", bootstrap.OneTimePassword)
	if err != nil {
		t.Fatalf("sign in with the one-time password: %v", err)
	}
	const newPassword = "owner-newPassword-1"
	if err := accounts.ChangePassword(ctx, first.Token, bootstrap.OneTimePassword, newPassword); err != nil {
		t.Fatalf("replace the one-time password: %v", err)
	}
	signedIn, err := accounts.Login(ctx, "owner", newPassword)
	if err != nil {
		t.Fatalf("sign in as the owner: %v", err)
	}

	handler := identity.NewAPI(accounts).Handler(NewAPI(New(staticApps{installed()})).Handler())
	request := httptest.NewRequest(http.MethodGet, "/api/v1/apps", nil)
	request.Header.Set("Authorization", "Bearer "+signedIn.Token)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d %s, want 200", recorder.Code, recorder.Body.String())
	}
	if contentType := recorder.Header().Get("Content-Type"); contentType != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", contentType)
	}
	var answer struct {
		Items []struct {
			Extension string `json:"extension"`
			Component string `json:"component"`
			Phase     string `json:"phase"`
			Manifest  struct {
				ID   string `json:"id"`
				Name string `json:"name"`
			} `json:"manifest"`
		} `json:"items"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the projection: %v", err)
	}
	if len(answer.Items) != 1 {
		t.Fatalf("items = %+v, want the one installed application", answer.Items)
	}
	item := answer.Items[0]
	if item.Extension != "kos.files" || item.Component != "kos-filemanager" ||
		item.Phase != "Ready" || item.Manifest.ID != "files" || item.Manifest.Name != "Files" {
		t.Fatalf("item = %+v, want the installed application's declaration", item)
	}
}
