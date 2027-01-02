package controlplane

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	credentialpkg "github.com/tsic404/kosd/pkg/credential"
)

func decodeFailureError(t *testing.T, response *httptest.ResponseRecorder) Error {
	t.Helper()
	var body struct {
		Error Error `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode failure answer %s: %v", response.Body.String(), err)
	}
	return body.Error
}

func TestChannelCredentialWrite__mapsExternalStoreUnavailability(t *testing.T) {
	t.Run("confirmed unavailable", func(t *testing.T) {
		store := newFakeCredentialStore()
		store.putErr = fmt.Errorf("%w: access document missing", credentialpkg.ErrStoreUnavailable)
		server := channelServer(store, nil, nil, nil, nil, nil)
		response := createChannel(t, server, channelManifest("hooks", channelEndpoint, channelBearerToken, ""))
		if response.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d (%s), want 503", response.Code, response.Body.String())
		}
		failure := decodeFailureError(t, response)
		if failure.Code != CodeCredentialStoreUnavailable || failure.Stage != StageApply || !failure.Retryable || failure.RequiresUserAction || failure.SideEffects != SideEffectsNone {
			t.Fatalf("failure = %+v, want credential_store_unavailable apply retryable with no side effects", failure)
		}
	})
	t.Run("unconfirmed write", func(t *testing.T) {
		store := newFakeCredentialStore()
		store.putErr = fmt.Errorf("%w: patch answer lost", credentialpkg.ErrWriteUnconfirmed)
		server := channelServer(store, nil, nil, nil, nil, nil)
		response := createChannel(t, server, channelManifest("hooks", channelEndpoint, channelBearerToken, ""))
		if response.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d (%s), want 503", response.Code, response.Body.String())
		}
		failure := decodeFailureError(t, response)
		if failure.Code != CodeCredentialStoreUnavailable || failure.Stage != StageApply || failure.SideEffects != SideEffectsUnknown {
			t.Fatalf("failure = %+v, want credential_store_unavailable apply with unknown side effects", failure)
		}
	})
	t.Run("read before write", func(t *testing.T) {
		stored := storedChannel(channelEndpoint, "7", "3")
		store := credentialStoreWith("hooks", `{"bearerToken":"previous"}`, 3)
		store.storedErr = fmt.Errorf("%w: access document invalid", credentialpkg.ErrStoreUnavailable)
		writer := &fakeExtensionWriter{}
		recorder := &writeRecorder{current: &unstructured.Unstructured{Object: stored}}
		server := channelServer(store, writer, nil, &fakeSource{objects: []ObservedObject{observe(stored)}}, recorder, nil)
		body := renderChannelManifest("hooks", "7", channelSpec("https://hooks.example.test/edited", nil), nil)
		response := updateChannel(t, server, "hooks", body)
		if response.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d (%s), want 503", response.Code, response.Body.String())
		}
		failure := decodeFailureError(t, response)
		if failure.Code != CodeCredentialStoreUnavailable || failure.Stage != StageApply || !failure.Retryable || failure.RequiresUserAction || failure.SideEffects != SideEffectsNone {
			t.Fatalf("failure = %+v, want credential_store_unavailable apply with no side effects", failure)
		}
		if store.puts != 0 || len(writer.writes) != 0 {
			t.Fatalf("puts = %d, executor writes = %d; want a store read failure to touch nothing", store.puts, len(writer.writes))
		}
	})
}
