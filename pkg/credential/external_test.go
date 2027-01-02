package credential

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

type externalRecordRequest struct {
	method        string
	path          string
	authorization string
	body          []byte
}

type externalRecordServer struct {
	t              *testing.T
	server         *httptest.Server
	caPEM          []byte
	mu             sync.Mutex
	secrets        map[string]*corev1.Secret
	requests       []externalRecordRequest
	patchErr       int
	commitThenFail int
	retryAfter     string
}

func newExternalRecordServer(t *testing.T) *externalRecordServer {
	t.Helper()
	cluster := &externalRecordServer{t: t, secrets: map[string]*corev1.Secret{}}
	cluster.server = httptest.NewTLSServer(http.HandlerFunc(cluster.serve))
	t.Cleanup(cluster.server.Close)
	cluster.caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cluster.server.Certificate().Raw})
	return cluster
}

func (c *externalRecordServer) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	c.mu.Lock()
	c.requests = append(c.requests, externalRecordRequest{method: r.Method, path: r.URL.Path, authorization: r.Header.Get("Authorization"), body: body})
	patchErr := c.patchErr
	commitThenFail := c.commitThenFail
	retryAfter := c.retryAfter
	c.mu.Unlock()
	if patchErr != 0 && r.Method == http.MethodPatch {
		if retryAfter != "" {
			w.Header().Set("Retry-After", retryAfter)
		}
		reason := metav1.StatusReasonInternalError
		if patchErr == http.StatusForbidden {
			reason = metav1.StatusReasonForbidden
		}
		writeExternalStatus(w, patchErr, reason, "injected patch failure")
		return
	}
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/api/v1/namespaces/"), "/")
	if len(parts) != 3 || parts[1] != "secrets" {
		writeExternalStatus(w, http.StatusNotFound, metav1.StatusReasonNotFound, "not found")
		return
	}
	namespace, name := parts[0], parts[2]
	c.mu.Lock()
	secret := c.secrets[name]
	if secret == nil || secret.Namespace != namespace {
		c.mu.Unlock()
		writeExternalStatus(w, http.StatusNotFound, metav1.StatusReasonNotFound, "not found")
		return
	}
	switch r.Method {
	case http.MethodGet:
		copy := secret.DeepCopy()
		c.mu.Unlock()
		writeExternalSecret(w, http.StatusOK, copy)
	case http.MethodPatch:
		var patch struct {
			Metadata struct {
				UID             string `json:"uid"`
				ResourceVersion string `json:"resourceVersion"`
			} `json:"metadata"`
			Data map[string]*string `json:"data"`
		}
		if err := json.Unmarshal(body, &patch); err != nil {
			c.mu.Unlock()
			writeExternalStatus(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, "bad patch")
			return
		}
		if patch.Metadata.UID != "" && patch.Metadata.UID != string(secret.UID) {
			c.mu.Unlock()
			writeExternalStatus(w, http.StatusConflict, metav1.StatusReasonConflict, "uid mismatch")
			return
		}
		if patch.Metadata.ResourceVersion != "" && patch.Metadata.ResourceVersion != secret.ResourceVersion {
			c.mu.Unlock()
			writeExternalStatus(w, http.StatusConflict, metav1.StatusReasonConflict, "resourceVersion mismatch")
			return
		}
		if secret.Data == nil {
			secret.Data = map[string][]byte{}
		}
		for key, value := range patch.Data {
			if value == nil {
				delete(secret.Data, key)
				continue
			}
			decoded, err := base64.StdEncoding.DecodeString(*value)
			if err != nil {
				c.mu.Unlock()
				writeExternalStatus(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, "bad base64")
				return
			}
			secret.Data[key] = decoded
		}
		secret.ResourceVersion += "1"
		copy := secret.DeepCopy()
		c.mu.Unlock()
		if commitThenFail != 0 {
			if retryAfter != "" {
				w.Header().Set("Retry-After", retryAfter)
			}
			writeExternalStatus(w, commitThenFail, metav1.StatusReasonInternalError, "injected unconfirmed patch")
			return
		}
		writeExternalSecret(w, http.StatusOK, copy)
	default:
		c.mu.Unlock()
		writeExternalStatus(w, http.StatusMethodNotAllowed, metav1.StatusReasonMethodNotAllowed, "method not allowed")
	}
}

func writeExternalSecret(w http.ResponseWriter, status int, secret *corev1.Secret) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(secret)
}

func writeExternalStatus(w http.ResponseWriter, status int, reason metav1.StatusReason, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(metav1.Status{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"},
		Status:   metav1.StatusFailure,
		Message:  message,
		Reason:   reason,
		Code:     int32(status),
	})
}

const externalTestNamespace = "kos-credentials-install-1"

func (c *externalRecordServer) seed(name, uid string, installation string, secretType corev1.SecretType, data map[string][]byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if data == nil {
		data = map[string][]byte{}
	}
	c.secrets[name] = &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: externalTestNamespace, UID: types.UID(uid), ResourceVersion: "7",
			Annotations: map[string]string{InstallationUIDAnnotation: installation},
		},
		Type: secretType,
		Data: data,
	}
}

func (c *externalRecordServer) seedRecords() {
	c.seed(CredentialSecret, "credential-uid", "install-1", corev1.SecretTypeOpaque, map[string][]byte{})
	c.seed(AttemptLedger, "ledger-uid", "install-1", corev1.SecretTypeOpaque, map[string][]byte{AttemptLedgerKey: []byte("{}")})
}

func (c *externalRecordServer) secret(name string) *corev1.Secret {
	c.mu.Lock()
	defer c.mu.Unlock()
	if secret := c.secrets[name]; secret != nil {
		return secret.DeepCopy()
	}
	return nil
}

func (c *externalRecordServer) requestCount(method string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	count := 0
	for _, request := range c.requests {
		if request.method == method {
			count++
		}
	}
	return count
}

func (c *externalRecordServer) lastRequest() externalRecordRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.requests[len(c.requests)-1]
}

func (c *externalRecordServer) requestSnapshot() []externalRecordRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]externalRecordRequest(nil), c.requests...)
}

func writeExternalAccessFile(t *testing.T, dir string, values map[string]any) {
	t.Helper()
	data, err := json.Marshal(values)
	if err != nil {
		t.Fatalf("encode access document: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, AccessFileName), data, 0o600); err != nil {
		t.Fatalf("write access document: %v", err)
	}
}

func externalAccessValues(cluster *externalRecordServer) map[string]any {
	return map[string]any{
		"schemaVersion":          1,
		"installationUid":        "install-1",
		"managedClusterUid":      "managed-cluster-uid",
		"namespace":              externalTestNamespace,
		"namespaceUid":           "namespace-uid",
		"credentialSecretUid":    "credential-uid",
		"attemptLedgerSecretUid": "ledger-uid",
		"serviceAccountUid":      "service-account-uid",
		"server":                 cluster.server.URL,
		"caBundle":               string(cluster.caPEM),
		"token":                  "access-token-1",
		"expiresAt":              time.Now().Add(time.Hour).UTC().Format(time.RFC3339),
	}
}

func newExternalTestStore(t *testing.T) (*externalRecordServer, string, *ExternalCredentials) {
	t.Helper()
	cluster := newExternalRecordServer(t)
	cluster.seedRecords()
	dir := t.TempDir()
	writeExternalAccessFile(t, dir, externalAccessValues(cluster))
	return cluster, dir, NewExternalCredentials(dir)
}

func TestExternalCredentialRecord__writesOnlyItsKeysAndRotatesTheAccessToken(t *testing.T) {
	ctx := context.Background()
	cluster, dir, credentials := newExternalTestStore(t)

	first, _, err := credentials.PutRevision(ctx, "alpha", `{"bearerToken":"one"}`)
	if err != nil || first != 1 {
		t.Fatalf("first write = (%d, %v), want revision 1", first, err)
	}
	second, _, err := credentials.PutRevision(ctx, "beta", `{"bearerToken":"two"}`)
	if err != nil || second != 1 {
		t.Fatalf("second write = (%d, %v), want revision 1", second, err)
	}
	stored := cluster.secret(CredentialSecret)
	if len(stored.Data) != 2 || stored.Data["alpha"] == nil || stored.Data["beta"] == nil {
		t.Fatalf("stored channel keys = %v, want only alpha and beta", stored.Data)
	}
	for _, name := range []string{"alpha", "beta"} {
		if _, err := decodeExternalCredentialRecord(stored.Data[name]); err != nil {
			t.Fatalf("stored record %s is not a strict envelope: %v", name, err)
		}
	}

	patch := cluster.lastRequest()
	if patch.authorization != "Bearer access-token-1" {
		t.Fatalf("authorization = %q, want the access document token", patch.authorization)
	}
	var patchBody map[string]any
	if err := json.Unmarshal(patch.body, &patchBody); err != nil {
		t.Fatalf("decode patch body: %v", err)
	}
	metadata, _ := patchBody["metadata"].(map[string]any)
	if metadata["uid"] != "credential-uid" || metadata["resourceVersion"] != "71" {
		t.Fatalf("patch metadata = %v, want the read UID and resourceVersion", metadata)
	}
	data, _ := patchBody["data"].(map[string]any)
	if len(data) != 1 || data["beta"] == nil {
		t.Fatalf("patch data = %v, want only the target channel key", data)
	}

	rotated := externalAccessValues(cluster)
	rotated["token"] = "access-token-2"
	rotated["expiresAt"] = time.Now().Add(2 * time.Hour).UTC().Format(time.RFC3339)
	writeExternalAccessFile(t, dir, rotated)
	if _, _, _, err := credentials.Stored(ctx, "alpha"); err != nil {
		t.Fatalf("read after renewal: %v", err)
	}
	if got := cluster.lastRequest().authorization; got != "Bearer access-token-2" {
		t.Fatalf("authorization after renewal = %q, want the renewed token", got)
	}

	changed := externalAccessValues(cluster)
	changed["token"] = "access-token-3"
	changed["managedClusterUid"] = "another-cluster"
	writeExternalAccessFile(t, dir, changed)
	before := len(cluster.requestSnapshot())
	if _, _, _, err := credentials.Stored(ctx, "alpha"); !errors.Is(err, ErrStoreUnavailable) {
		t.Fatalf("identity-changing access document error = %v, want ErrStoreUnavailable", err)
	}
	if len(cluster.requestSnapshot()) != before {
		t.Fatal("an identity-changing access document still sent a record request")
	}
}

func TestExternalCredentialRecord__clearsAndRollsBackWithoutTouchingOtherChannels(t *testing.T) {
	ctx := context.Background()
	_, _, credentials := newExternalTestStore(t)
	if _, _, err := credentials.PutRevision(ctx, "alpha", `{"bearerToken":"one"}`); err != nil {
		t.Fatalf("seed alpha: %v", err)
	}
	if _, _, err := credentials.PutRevision(ctx, "beta", `{"bearerToken":"two"}`); err != nil {
		t.Fatalf("seed beta: %v", err)
	}
	revision, _, err := credentials.PutRevision(ctx, "alpha", "")
	if err != nil || revision != 2 {
		t.Fatalf("clear alpha = (%d, %v), want revision 2", revision, err)
	}
	alphaCredential, alphaRevision, alphaExists, err := credentials.Stored(ctx, "alpha")
	if err != nil || !alphaExists || alphaCredential != "" || alphaRevision != 2 {
		t.Fatalf("alpha after clear = (%q, %d, %v, %v), want an empty record at revision 2", alphaCredential, alphaRevision, alphaExists, err)
	}
	betaCredential, betaRevision, betaExists, err := credentials.Stored(ctx, "beta")
	if err != nil || !betaExists || betaCredential != `{"bearerToken":"two"}` || betaRevision != 1 {
		t.Fatalf("beta after alpha clear = (%q, %d, %v, %v), want beta untouched", betaCredential, betaRevision, betaExists, err)
	}

	_, restore, err := credentials.PutRevision(ctx, "gamma", `{"bearerToken":"three"}`)
	if err != nil {
		t.Fatalf("add gamma: %v", err)
	}
	if err := restore(ctx); err != nil {
		t.Fatalf("restore gamma: %v", err)
	}
	if _, _, exists, err := credentials.Stored(ctx, "gamma"); err != nil || exists {
		t.Fatalf("gamma after rollback = (exists %v, err %v), want the key removed", exists, err)
	}
	if _, _, exists, err := credentials.Stored(ctx, "beta"); err != nil || !exists {
		t.Fatalf("beta after gamma rollback = (exists %v, err %v), want beta kept", exists, err)
	}
}

func TestExternalCredentialRecord__rejectsMissingMismatchedAndIllegalRecords(t *testing.T) {
	ctx := context.Background()
	t.Run("missing record secret is unavailable and never created", func(t *testing.T) {
		cluster := newExternalRecordServer(t)
		dir := t.TempDir()
		writeExternalAccessFile(t, dir, externalAccessValues(cluster))
		credentials := NewExternalCredentials(dir)
		if _, _, _, err := credentials.Stored(ctx, "alpha"); !errors.Is(err, ErrStoreUnavailable) {
			t.Fatalf("missing record error = %v, want ErrStoreUnavailable", err)
		}
		if cluster.requestCount(http.MethodPost) != 0 || cluster.secret(CredentialSecret) != nil {
			t.Fatal("the credential client created the missing record")
		}
	})
	t.Run("wrong type uid annotation and illegal values are unavailable", func(t *testing.T) {
		cases := []struct {
			name   string
			mutate func(*externalRecordServer, map[string]any)
		}{
			{name: "wrong type", mutate: func(cluster *externalRecordServer, _ map[string]any) {
				cluster.seed(CredentialSecret, "credential-uid", "install-1", corev1.SecretTypeTLS, map[string][]byte{})
			}},
			{name: "wrong uid", mutate: func(_ *externalRecordServer, values map[string]any) {
				values["credentialSecretUid"] = "another-uid"
			}},
			{name: "wrong ownership", mutate: func(cluster *externalRecordServer, _ map[string]any) {
				cluster.seed(CredentialSecret, "credential-uid", "another-install", corev1.SecretTypeOpaque, map[string][]byte{})
			}},
			{name: "legacy raw credential", mutate: func(cluster *externalRecordServer, _ map[string]any) {
				cluster.seed(CredentialSecret, "credential-uid", "install-1", corev1.SecretTypeOpaque, map[string][]byte{"alpha": []byte(`{"bearerToken":"one"}`)})
			}},
			{name: "illegal envelope beside target", mutate: func(cluster *externalRecordServer, _ map[string]any) {
				cluster.seed(CredentialSecret, "credential-uid", "install-1", corev1.SecretTypeOpaque, map[string][]byte{"broken": []byte(`{"format":"wrong","revision":1}`)})
			}},
		}
		for _, testCase := range cases {
			t.Run(testCase.name, func(t *testing.T) {
				cluster := newExternalRecordServer(t)
				cluster.seedRecords()
				dir := t.TempDir()
				values := externalAccessValues(cluster)
				testCase.mutate(cluster, values)
				writeExternalAccessFile(t, dir, values)
				credentials := NewExternalCredentials(dir)
				if _, _, _, err := credentials.Stored(ctx, "alpha"); !errors.Is(err, ErrStoreUnavailable) {
					t.Fatalf("Stored() error = %v, want ErrStoreUnavailable", err)
				}
				if cluster.requestCount(http.MethodPatch) != 0 {
					t.Fatal("a read failure still wrote the record")
				}
			})
		}
	})
	t.Run("missing channel key is not set without a write", func(t *testing.T) {
		cluster, _, credentials := newExternalTestStore(t)
		if _, _, exists, err := credentials.Stored(ctx, "missing"); err != nil || exists {
			t.Fatalf("missing key = (exists %v, err %v), want not set", exists, err)
		}
		if _, _, err := credentials.PutRevision(ctx, "missing", ""); err != nil {
			t.Fatalf("clear missing key: %v", err)
		}
		if cluster.requestCount(http.MethodPatch) != 0 {
			t.Fatal("clearing a missing key still patched the record")
		}
	})
}

func TestExternalAttemptLedger__storesExpiryAndRejectsMalformedLedgers(t *testing.T) {
	ctx := context.Background()
	expiresAt := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	const earlierActivationUID = "123e4567-e89b-42d3-a456-426614174001"
	const replacementActivationUID = "123e4567-e89b-42d3-a456-426614174002"
	t.Run("stores the issuance expiry and keeps existing entries", func(t *testing.T) {
		cluster := newExternalRecordServer(t)
		cluster.seedRecords()
		cluster.seed(AttemptLedger, "ledger-uid", "install-1", corev1.SecretTypeOpaque, map[string][]byte{
			AttemptLedgerKey: []byte(`{"` + earlierActivationUID + `/attempt":"2000-01-01T00:00:00Z"}`),
		})
		dir := t.TempDir()
		writeExternalAccessFile(t, dir, externalAccessValues(cluster))
		ledger := NewExternalLedger(NewAccessProvider(dir))
		issued, err := ledger.Claim(ctx, approvedActivationUID, "attempt-1", expiresAt)
		if err != nil || !issued {
			t.Fatalf("first claim = (%v, %v), want issued", issued, err)
		}
		var attempts map[string]string
		if err := json.Unmarshal(cluster.secret(AttemptLedger).Data[AttemptLedgerKey], &attempts); err != nil {
			t.Fatalf("decode stored attempts: %v", err)
		}
		if attempts[approvedActivationUID+"/attempt-1"] != "2030-01-02T03:04:05Z" {
			t.Fatalf("stored attempt = %q, want the issuance expiry", attempts[approvedActivationUID+"/attempt-1"])
		}
		if attempts[earlierActivationUID+"/attempt"] != "2000-01-01T00:00:00Z" {
			t.Fatal("the ledger pruned an existing entry")
		}
		replayed, err := ledger.Claim(ctx, approvedActivationUID, "attempt-1", expiresAt)
		if err != nil || replayed {
			t.Fatalf("replay claim = (%v, %v), want closed", replayed, err)
		}
		withSlash, err := ledger.Claim(ctx, approvedActivationUID, "attempt/with/slash", expiresAt)
		if err != nil || !withSlash {
			t.Fatalf("attempt id with slash = (%v, %v), want the raw attempt id kept", withSlash, err)
		}
		if err := json.Unmarshal(cluster.secret(AttemptLedger).Data[AttemptLedgerKey], &attempts); err != nil {
			t.Fatalf("decode second stored attempts: %v", err)
		}
		if attempts[approvedActivationUID+"/attempt/with/slash"] != "2030-01-02T03:04:05Z" {
			t.Fatal("the attempt id with a slash was not stored at the first-slash split")
		}
		// A re-enabled controller gets a new activation identity, so the same
		// attempt id is usable again while the earlier enablement stays closed.
		consumed, err := ledger.Consumed(ctx, replacementActivationUID, "attempt-1")
		if err != nil || consumed {
			t.Fatalf("Consumed() before re-enable = (%v, %v), want unused", consumed, err)
		}
		reenabled, err := ledger.Claim(ctx, replacementActivationUID, "attempt-1", expiresAt)
		if err != nil || !reenabled {
			t.Fatalf("re-enabled claim = (%v, %v), want issued", reenabled, err)
		}
		if err := json.Unmarshal(cluster.secret(AttemptLedger).Data[AttemptLedgerKey], &attempts); err != nil {
			t.Fatalf("decode third stored attempts: %v", err)
		}
		if attempts[replacementActivationUID+"/attempt-1"] != "2030-01-02T03:04:05Z" {
			t.Fatal("the re-enabled activation identity was not recorded with its own key")
		}
		stillClosed, err := ledger.Consumed(ctx, approvedActivationUID, "attempt-1")
		if err != nil || !stillClosed {
			t.Fatalf("earlier enablement Consumed() = (%v, %v), want still consumed", stillClosed, err)
		}
	})
	t.Run("rejects a missing or non-canonical activation identity", func(t *testing.T) {
		cluster := newExternalRecordServer(t)
		cluster.seedRecords()
		dir := t.TempDir()
		writeExternalAccessFile(t, dir, externalAccessValues(cluster))
		ledger := NewExternalLedger(NewAccessProvider(dir))
		for name, identity := range map[string]string{
			"empty":        "",
			"installation": "install-1",
			"uppercase":    strings.ToUpper(approvedActivationUID),
			"short":        "123e4567-e89b-42d3-a456-42661417400",
		} {
			t.Run(name, func(t *testing.T) {
				issued, err := ledger.Claim(ctx, identity, "attempt-1", expiresAt)
				if issued || !errors.Is(err, ErrStoreUnavailable) {
					t.Fatalf("Claim() = (%v, %v), want unavailable", issued, err)
				}
				consumed, err := ledger.Consumed(ctx, identity, "attempt-1")
				if consumed || !errors.Is(err, ErrStoreUnavailable) {
					t.Fatalf("Consumed() = (%v, %v), want unavailable", consumed, err)
				}
			})
		}
		if cluster.requestCount(http.MethodPost) != 0 || cluster.requestCount(http.MethodPatch) != 0 {
			t.Fatal("an invalid activation identity still touched the ledger")
		}
	})
	t.Run("missing and malformed ledgers are unavailable without a write", func(t *testing.T) {
		cases := []struct {
			name   string
			mutate func(*externalRecordServer, map[string]any)
		}{
			{name: "missing ledger secret", mutate: func(cluster *externalRecordServer, _ map[string]any) { cluster.deleteSecret(AttemptLedger) }},
			{name: "missing attempts key", mutate: func(cluster *externalRecordServer, _ map[string]any) {
				cluster.seed(AttemptLedger, "ledger-uid", "install-1", corev1.SecretTypeOpaque, map[string][]byte{"other": []byte("{}")})
			}},
			{name: "duplicate keys", mutate: func(cluster *externalRecordServer, _ map[string]any) {
				cluster.seed(AttemptLedger, "ledger-uid", "install-1", corev1.SecretTypeOpaque, map[string][]byte{AttemptLedgerKey: []byte(`{"` + approvedActivationUID + `/attempt-1":"2030-01-02T03:04:05Z","` + approvedActivationUID + `/attempt-1":"2030-01-02T03:04:05Z"}`)})
			}},
			{name: "illegal key", mutate: func(cluster *externalRecordServer, _ map[string]any) {
				cluster.seed(AttemptLedger, "ledger-uid", "install-1", corev1.SecretTypeOpaque, map[string][]byte{AttemptLedgerKey: []byte(`{"badkey":"2030-01-02T03:04:05Z"}`)})
			}},
			{name: "installation scoped key", mutate: func(cluster *externalRecordServer, _ map[string]any) {
				cluster.seed(AttemptLedger, "ledger-uid", "install-1", corev1.SecretTypeOpaque, map[string][]byte{AttemptLedgerKey: []byte(`{"install-1/attempt-1":"2030-01-02T03:04:05Z"}`)})
			}},
			{name: "uppercase activation uid key", mutate: func(cluster *externalRecordServer, _ map[string]any) {
				cluster.seed(AttemptLedger, "ledger-uid", "install-1", corev1.SecretTypeOpaque, map[string][]byte{AttemptLedgerKey: []byte(`{"` + strings.ToUpper(approvedActivationUID) + `/attempt-1":"2030-01-02T03:04:05Z"}`)})
			}},
			{name: "illegal expiry", mutate: func(cluster *externalRecordServer, _ map[string]any) {
				cluster.seed(AttemptLedger, "ledger-uid", "install-1", corev1.SecretTypeOpaque, map[string][]byte{AttemptLedgerKey: []byte(`{"` + approvedActivationUID + `/attempt-1":"not-a-time"}`)})
			}},
			{name: "non Z expiry", mutate: func(cluster *externalRecordServer, _ map[string]any) {
				cluster.seed(AttemptLedger, "ledger-uid", "install-1", corev1.SecretTypeOpaque, map[string][]byte{AttemptLedgerKey: []byte(`{"` + approvedActivationUID + `/attempt-1":"2030-01-02T03:04:05+00:00"}`)})
			}},
			{name: "wrong uid", mutate: func(_ *externalRecordServer, values map[string]any) { values["attemptLedgerSecretUid"] = "another-uid" }},
			{name: "wrong ownership", mutate: func(cluster *externalRecordServer, _ map[string]any) {
				cluster.seed(AttemptLedger, "ledger-uid", "another-install", corev1.SecretTypeOpaque, map[string][]byte{AttemptLedgerKey: []byte("{}")})
			}},
		}
		for _, testCase := range cases {
			t.Run(testCase.name, func(t *testing.T) {
				cluster := newExternalRecordServer(t)
				cluster.seedRecords()
				dir := t.TempDir()
				values := externalAccessValues(cluster)
				testCase.mutate(cluster, values)
				writeExternalAccessFile(t, dir, values)
				ledger := NewExternalLedger(NewAccessProvider(dir))
				issued, err := ledger.Claim(ctx, approvedActivationUID, "attempt-1", expiresAt)
				if err == nil || issued || !errors.Is(err, ErrStoreUnavailable) {
					t.Fatalf("Claim() = (%v, %v), want unavailable", issued, err)
				}
				if cluster.requestCount(http.MethodPost) != 0 || cluster.requestCount(http.MethodPatch) != 0 {
					t.Fatal("an unavailable ledger was created or overwritten")
				}
			})
		}
	})
}

func (c *externalRecordServer) deleteSecret(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.secrets, name)
}

func TestExternalCredentialRecord__classifiesUnconfirmedWrites(t *testing.T) {
	cluster, _, credentials := newExternalTestStore(t)
	cluster.mu.Lock()
	cluster.patchErr = http.StatusInternalServerError
	cluster.mu.Unlock()
	if _, _, err := credentials.PutRevision(context.Background(), "alpha", `{"bearerToken":"one"}`); !errors.Is(err, ErrWriteUnconfirmed) {
		t.Fatalf("500 patch error = %v, want an unconfirmed write", err)
	}
	cluster.mu.Lock()
	cluster.patchErr = http.StatusForbidden
	cluster.mu.Unlock()
	if _, _, err := credentials.PutRevision(context.Background(), "alpha", `{"bearerToken":"one"}`); !errors.Is(err, ErrStoreUnavailable) || errors.Is(err, ErrWriteUnconfirmed) {
		t.Fatalf("403 patch error = %v, want a confirmed unavailable write", err)
	}
}

func TestExternalCredentialRecord__doesNotReplayAnUnknownWrite(t *testing.T) {
	ctx := context.Background()
	cluster, _, credentials := newExternalTestStore(t)
	if _, _, err := credentials.PutRevision(ctx, "alpha", `{"bearerToken":"one"}`); err != nil {
		t.Fatalf("seed first revision: %v", err)
	}
	patches := cluster.requestCount(http.MethodPatch)
	cluster.mu.Lock()
	cluster.commitThenFail = http.StatusServiceUnavailable
	cluster.retryAfter = "1"
	cluster.mu.Unlock()
	if _, _, err := credentials.PutRevision(ctx, "alpha", `{"bearerToken":"two"}`); !errors.Is(err, ErrWriteUnconfirmed) {
		t.Fatalf("committed 503 with Retry-After = %v, want an unconfirmed write", err)
	}
	if cluster.requestCount(http.MethodPatch) != patches+1 {
		t.Fatalf("PATCH requests = %d, want exactly one after the committed write", cluster.requestCount(http.MethodPatch))
	}
	cluster.mu.Lock()
	cluster.commitThenFail = 0
	cluster.retryAfter = ""
	cluster.mu.Unlock()
	credential, revision, exists, err := credentials.Stored(ctx, "alpha")
	if err != nil || !exists || credential != `{"bearerToken":"two"}` || revision != 2 {
		t.Fatalf("stored record = (%q, %d, %v, %v), want the committed revision 2", credential, revision, exists, err)
	}
}

func TestExternalCredentialRecord__doesNotReplayAnUnknownRestore(t *testing.T) {
	ctx := context.Background()
	cluster, _, credentials := newExternalTestStore(t)
	if _, _, err := credentials.PutRevision(ctx, "alpha", `{"bearerToken":"one"}`); err != nil {
		t.Fatalf("seed first revision: %v", err)
	}
	_, restore, err := credentials.PutRevision(ctx, "alpha", `{"bearerToken":"two"}`)
	if err != nil {
		t.Fatalf("seed second revision: %v", err)
	}
	patches := cluster.requestCount(http.MethodPatch)
	cluster.mu.Lock()
	cluster.commitThenFail = http.StatusServiceUnavailable
	cluster.retryAfter = "1"
	cluster.mu.Unlock()
	if err := restore(ctx); !errors.Is(err, ErrWriteUnconfirmed) {
		t.Fatalf("committed restore 503 with Retry-After = %v, want an unconfirmed write", err)
	}
	if cluster.requestCount(http.MethodPatch) != patches+1 {
		t.Fatalf("PATCH requests = %d, want exactly one after the committed restore", cluster.requestCount(http.MethodPatch))
	}
	cluster.mu.Lock()
	cluster.commitThenFail = 0
	cluster.retryAfter = ""
	cluster.mu.Unlock()
	credential, revision, exists, err := credentials.Stored(ctx, "alpha")
	if err != nil || !exists || credential != `{"bearerToken":"one"}` || revision != 1 {
		t.Fatalf("restored record = (%q, %d, %v, %v), want the previous revision 1", credential, revision, exists, err)
	}
}

func TestExternalCredentialRecord__refusesToIncrementTheMaximumRevision(t *testing.T) {
	ctx := context.Background()
	cluster, _, credentials := newExternalTestStore(t)
	maximum, err := encodeCredentialRecord(`{"bearerToken":"one"}`, math.MaxInt64)
	if err != nil {
		t.Fatalf("encode maximum revision: %v", err)
	}
	other, err := encodeCredentialRecord(`{"bearerToken":"other"}`, 2)
	if err != nil {
		t.Fatalf("encode other record: %v", err)
	}
	cluster.seed(CredentialSecret, "credential-uid", "install-1", corev1.SecretTypeOpaque, map[string][]byte{
		"hooks": maximum,
		"other": other,
	})
	patches := cluster.requestCount(http.MethodPatch)
	for name, value := range map[string]string{
		"replace": `{"bearerToken":"two"}`,
		"clear":   "",
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, err := credentials.PutRevision(ctx, "hooks", value); !errors.Is(err, ErrStoreUnavailable) || errors.Is(err, ErrWriteUnconfirmed) {
				t.Fatalf("PutRevision() error = %v, want confirmed store unavailability", err)
			}
		})
	}
	if cluster.requestCount(http.MethodPatch) != patches {
		t.Fatal("a rejected maximum-revision change still patched the record")
	}
	revision, _, err := credentials.PutRevision(ctx, "hooks", `{"bearerToken":"one"}`)
	if err != nil || revision != math.MaxInt64 {
		t.Fatalf("same-value PutRevision() = (%d, %v), want the unchanged maximum revision", revision, err)
	}
	if cluster.requestCount(http.MethodPatch) != patches {
		t.Fatal("a same-value request still patched the record")
	}
	credential, revision, exists, err := credentials.Stored(ctx, "hooks")
	if err != nil || !exists || credential != `{"bearerToken":"one"}` || revision != math.MaxInt64 {
		t.Fatalf("hooks record = (%q, %d, %v, %v), want the original record", credential, revision, exists, err)
	}
	credential, revision, exists, err = credentials.Stored(ctx, "other")
	if err != nil || !exists || credential != `{"bearerToken":"other"}` || revision != 2 {
		t.Fatalf("other record = (%q, %d, %v, %v), want it still readable", credential, revision, exists, err)
	}
}

func TestExternalAccessDocument__rejectsMalformedAndExpiredFiles(t *testing.T) {
	cluster := newExternalRecordServer(t)
	cluster.seedRecords()
	base := externalAccessValues(cluster)
	mutations := []struct {
		name string
		edit func(map[string]any)
	}{
		{name: "http server", edit: func(values map[string]any) { values["server"] = "http://example.test" }},
		{name: "userinfo", edit: func(values map[string]any) { values["server"] = "https://user@example.test" }},
		{name: "query", edit: func(values map[string]any) { values["server"] = "https://example.test?x=1" }},
		{name: "fragment", edit: func(values map[string]any) { values["server"] = "https://example.test#x" }},
		{name: "empty token", edit: func(values map[string]any) { values["token"] = "" }},
		{name: "token whitespace", edit: func(values map[string]any) { values["token"] = "token with space" }},
		{name: "namespace mismatch", edit: func(values map[string]any) { values["namespace"] = "another-namespace" }},
		{name: "bad ca", edit: func(values map[string]any) { values["caBundle"] = "not a cert" }},
		{name: "bad expiry", edit: func(values map[string]any) { values["expiresAt"] = "not-a-time" }},
		{name: "unknown field", edit: func(values map[string]any) { values["extra"] = "x" }},
		{name: "wrong version", edit: func(values map[string]any) { values["schemaVersion"] = 2 }},
	}
	for _, mutation := range mutations {
		t.Run(mutation.name, func(t *testing.T) {
			values := map[string]any{}
			for key, value := range base {
				values[key] = value
			}
			mutation.edit(values)
			dir := t.TempDir()
			writeExternalAccessFile(t, dir, values)
			if _, err := NewAccessProvider(dir).snapshot(); !errors.Is(err, ErrStoreUnavailable) {
				t.Fatalf("snapshot() error = %v, want ErrStoreUnavailable", err)
			}
		})
	}
	t.Run("duplicate key and missing field", func(t *testing.T) {
		dir := t.TempDir()
		data, _ := json.Marshal(base)
		duplicate := strings.Replace(string(data), `"token":"access-token-1"`, `"token":"access-token-1","token":"access-token-1"`, 1)
		if err := os.WriteFile(filepath.Join(dir, AccessFileName), []byte(duplicate), 0o600); err != nil {
			t.Fatalf("write duplicate: %v", err)
		}
		if _, err := NewAccessProvider(dir).snapshot(); !errors.Is(err, ErrStoreUnavailable) {
			t.Fatalf("duplicate access document error = %v, want ErrStoreUnavailable", err)
		}
		missing := map[string]any{}
		for key, value := range base {
			if key != "token" {
				missing[key] = value
			}
		}
		writeExternalAccessFile(t, dir, missing)
		if _, err := NewAccessProvider(dir).snapshot(); !errors.Is(err, ErrStoreUnavailable) {
			t.Fatalf("missing-field access document error = %v, want ErrStoreUnavailable", err)
		}
	})
	t.Run("expired exactly at expiresAt", func(t *testing.T) {
		dir := t.TempDir()
		exact := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
		values := map[string]any{}
		for key, value := range base {
			values[key] = value
		}
		values["expiresAt"] = exact.Format(time.RFC3339)
		writeExternalAccessFile(t, dir, values)
		provider := NewAccessProvider(dir)
		provider.Now = func() time.Time { return exact }
		if _, err := provider.snapshot(); !errors.Is(err, ErrStoreUnavailable) {
			t.Fatalf("expired access document error = %v, want ErrStoreUnavailable", err)
		}
	})
}

func TestExternalAccessDocument__pinsTheIdentityPresentAtStartup(t *testing.T) {
	cluster := newExternalRecordServer(t)
	cluster.seedRecords()
	dir := t.TempDir()
	writeExternalAccessFile(t, dir, externalAccessValues(cluster))
	provider := NewAccessProvider(dir)
	provider.Prime()
	changed := externalAccessValues(cluster)
	changed["managedClusterUid"] = "another-cluster"
	writeExternalAccessFile(t, dir, changed)
	if _, err := provider.snapshot(); !errors.Is(err, ErrStoreUnavailable) {
		t.Fatalf("snapshot after startup identity changed = %v, want ErrStoreUnavailable", err)
	}
}

func TestExternalCredentialRecord__missingAccessFileIsUnavailable(t *testing.T) {
	credentials := NewExternalCredentials(t.TempDir())
	if _, _, _, err := credentials.Stored(context.Background(), "alpha"); !errors.Is(err, ErrStoreUnavailable) {
		t.Fatalf("missing access file error = %v, want ErrStoreUnavailable", err)
	}
}

func TestExternalCredentialEntry__DeliversThroughTheDedicatedStoreAndLedger(t *testing.T) {
	cluster, dir, credentials := newExternalTestStore(t)
	if _, _, err := credentials.PutRevision(context.Background(), "hooks", `{"bearerToken":"previous"}`); err != nil {
		t.Fatalf("seed first revision: %v", err)
	}
	if _, _, err := credentials.PutRevision(context.Background(), "hooks", `{"bearerToken":"current"}`); err != nil {
		t.Fatalf("seed second revision: %v", err)
	}
	channel := channelObject("hooks", "channel-uid", map[string]any{
		"type": "webhook", "configuration": map[string]any{"endpoint": "https://hooks.example.test/notify"},
	})
	channel.SetGeneration(7)
	channel.SetAnnotations(map[string]string{
		CredentialRevisionAnnotation: "2",
		InstallAnnotation:            "install-1",
	})
	dynamicClient := channelClassClient(t, channel)
	channels := ExternalChannels{Dynamic: dynamicClient, Credentials: credentials}
	handler := approvedHandler(channels, credentials.Ledger(), approvedBindings())
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, peerRequest(t, matchingRequest()))
	if response.Code != http.StatusOK {
		t.Fatalf("delivery = %d (%s), want 200", response.Code, response.Body.String())
	}
	var delivered Response
	if err := json.Unmarshal(response.Body.Bytes(), &delivered); err != nil {
		t.Fatalf("decode delivered response: %v", err)
	}
	if delivered.ExpiresAt != "2026-12-07T12:00:30Z" {
		t.Fatalf("expiresAt = %q, want the handler clock plus the credential TTL", delivered.ExpiresAt)
	}
	var credentialPayload map[string]string
	if err := json.Unmarshal(delivered.Credential, &credentialPayload); err != nil || credentialPayload["bearerToken"] != "current" {
		t.Fatalf("credential = %s (%v), want the stored bearer token", delivered.Credential, err)
	}
	var attempts map[string]string
	if err := json.Unmarshal(cluster.secret(AttemptLedger).Data[AttemptLedgerKey], &attempts); err != nil {
		t.Fatalf("decode ledger: %v", err)
	}
	if attempts[approvedActivationUID+"/attempt-1"] != delivered.ExpiresAt {
		t.Fatalf("ledger value = %q, want the successful issuance expiry %q", attempts[approvedActivationUID+"/attempt-1"], delivered.ExpiresAt)
	}

	// A second request with the same attempt is closed, not issued again.
	replay := httptest.NewRecorder()
	handler.ServeHTTP(replay, peerRequest(t, matchingRequest()))
	if replay.Code != http.StatusConflict || !strings.Contains(replay.Body.String(), CodeAttemptClosed) {
		t.Fatalf("replay = %d (%s), want 409 %s", replay.Code, replay.Body.String(), CodeAttemptClosed)
	}

	// An unavailable access document leaves the entry unavailable and issues
	// nothing, while the previously consumed attempt stays closed.
	if err := os.Remove(filepath.Join(dir, AccessFileName)); err != nil {
		t.Fatalf("remove access document: %v", err)
	}
	unavailable := httptest.NewRecorder()
	handler.ServeHTTP(unavailable, peerRequest(t, strings.Replace(matchingRequest(), "attempt-1", "attempt-2", 1)))
	if unavailable.Code != http.StatusServiceUnavailable || !strings.Contains(unavailable.Body.String(), CodeUseUnavailable) {
		t.Fatalf("unavailable delivery = %d (%s), want 503 %s", unavailable.Code, unavailable.Body.String(), CodeUseUnavailable)
	}
	if strings.Contains(unavailable.Body.String(), "current") || strings.Contains(unavailable.Body.String(), "bearerToken") {
		t.Fatalf("unavailable delivery leaked credential data: %s", unavailable.Body.String())
	}
}

// externalEntryChannel seeds the record revisions and returns the channel the
// approved request names.
func externalEntryChannel(t *testing.T, credentials *ExternalCredentials) ChannelSource {
	t.Helper()
	if _, _, err := credentials.PutRevision(context.Background(), "hooks", `{"bearerToken":"previous"}`); err != nil {
		t.Fatalf("seed first revision: %v", err)
	}
	if _, _, err := credentials.PutRevision(context.Background(), "hooks", `{"bearerToken":"current"}`); err != nil {
		t.Fatalf("seed second revision: %v", err)
	}
	channel := channelObject("hooks", "channel-uid", map[string]any{
		"type": "webhook", "configuration": map[string]any{"endpoint": "https://hooks.example.test/notify"},
	})
	channel.SetGeneration(7)
	channel.SetAnnotations(map[string]string{
		CredentialRevisionAnnotation: "2",
		InstallAnnotation:            "install-1",
	})
	return ExternalChannels{Dynamic: channelClassClient(t, channel), Credentials: credentials}
}

// TestExternalCredentialEntry__rejectsABindingWithoutAnActivationIdentity pins
// that the external ledger cannot record an attempt without the activation
// identity its verified binding registers (KOSD-C-140).
func TestExternalCredentialEntry__rejectsABindingWithoutAnActivationIdentity(t *testing.T) {
	cluster, _, credentials := newExternalTestStore(t)
	channels := externalEntryChannel(t, credentials)
	for name, activation := range map[string]string{
		"missing":   "",
		"invalid":   "activation-1",
		"uppercase": strings.ToUpper(approvedActivationUID),
	} {
		t.Run(name, func(t *testing.T) {
			bindings := approvedBindings()
			bindings.bindings[0].ActivationUID = activation
			handler := approvedHandler(channels, credentials.Ledger(), bindings)
			patches := cluster.requestCount(http.MethodPatch)
			posts := cluster.requestCount(http.MethodPost)
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, peerRequest(t, matchingRequest()))
			if recorder.Code != http.StatusServiceUnavailable || !strings.Contains(recorder.Body.String(), CodeUseUnavailable) {
				t.Fatalf("entry = %d (%s), want 503 %s", recorder.Code, recorder.Body.String(), CodeUseUnavailable)
			}
			if strings.Contains(recorder.Body.String(), "bearerToken") || strings.Contains(recorder.Body.String(), "current") {
				t.Fatalf("entry leaked credential data: %s", recorder.Body.String())
			}
			if cluster.requestCount(http.MethodPatch) != patches || cluster.requestCount(http.MethodPost) != posts {
				t.Fatal("an unusable activation identity still wrote the ledger")
			}
			if got := string(cluster.secret(AttemptLedger).Data[AttemptLedgerKey]); got != "{}" {
				t.Fatalf("ledger attempts = %s, want untouched empty ledger", got)
			}
		})
	}
}

// TestExternalCredentialEntry__doesNotConsumeAnAttemptWhenTheCredentialReadFails
// pins that a 503 returned before issuance leaves the same attempt id usable
// after the record recovers, and that a successful issuance still closes it.
func TestExternalCredentialEntry__doesNotConsumeAnAttemptWhenTheCredentialReadFails(t *testing.T) {
	cluster, _, credentials := newExternalTestStore(t)
	channels := externalEntryChannel(t, credentials)
	handler := approvedHandler(channels, credentials.Ledger(), approvedBindings())
	record := cluster.secret(CredentialSecret)
	broken := map[string][]byte{"hooks": []byte(`{"format":"wrong","revision":2}`)}
	cluster.seed(CredentialSecret, "credential-uid", "install-1", corev1.SecretTypeOpaque, broken)

	failed := httptest.NewRecorder()
	handler.ServeHTTP(failed, peerRequest(t, matchingRequest()))
	if failed.Code != http.StatusServiceUnavailable || !strings.Contains(failed.Body.String(), CodeUseUnavailable) {
		t.Fatalf("entry with an illegal record = %d (%s), want 503 %s", failed.Code, failed.Body.String(), CodeUseUnavailable)
	}
	if got := string(cluster.secret(AttemptLedger).Data[AttemptLedgerKey]); got != "{}" {
		t.Fatalf("ledger attempts after the failed read = %s, want none consumed", got)
	}

	cluster.seed(CredentialSecret, "credential-uid", "install-1", corev1.SecretTypeOpaque, record.Data)
	recovered := httptest.NewRecorder()
	handler.ServeHTTP(recovered, peerRequest(t, matchingRequest()))
	if recovered.Code != http.StatusOK {
		t.Fatalf("entry after the record recovered = %d (%s), want the original attempt issued", recovered.Code, recovered.Body.String())
	}
	var delivered Response
	if err := json.Unmarshal(recovered.Body.Bytes(), &delivered); err != nil {
		t.Fatalf("decode delivered response: %v", err)
	}
	var attempts map[string]string
	if err := json.Unmarshal(cluster.secret(AttemptLedger).Data[AttemptLedgerKey], &attempts); err != nil {
		t.Fatalf("decode ledger: %v", err)
	}
	if attempts[approvedActivationUID+"/attempt-1"] != delivered.ExpiresAt {
		t.Fatalf("ledger value = %q, want the issuance expiry %q", attempts[approvedActivationUID+"/attempt-1"], delivered.ExpiresAt)
	}
	replay := httptest.NewRecorder()
	handler.ServeHTTP(replay, peerRequest(t, matchingRequest()))
	if replay.Code != http.StatusConflict || !strings.Contains(replay.Body.String(), CodeAttemptClosed) {
		t.Fatalf("replay = %d (%s), want 409 %s", replay.Code, replay.Body.String(), CodeAttemptClosed)
	}
}

// TestExternalCredentialEntry__closesAnAttemptWhoseLedgerCommitWasUnconfirmed
// pins that a 503 for an unclear ledger write never returns a credential, and
// that the same attempt answers closed once the committed write is observable.
func TestExternalCredentialEntry__closesAnAttemptWhoseLedgerCommitWasUnconfirmed(t *testing.T) {
	cluster, _, credentials := newExternalTestStore(t)
	channels := externalEntryChannel(t, credentials)
	handler := approvedHandler(channels, credentials.Ledger(), approvedBindings())
	patches := cluster.requestCount(http.MethodPatch)
	cluster.mu.Lock()
	cluster.commitThenFail = http.StatusServiceUnavailable
	cluster.retryAfter = "1"
	cluster.mu.Unlock()

	unconfirmed := httptest.NewRecorder()
	handler.ServeHTTP(unconfirmed, peerRequest(t, matchingRequest()))
	if unconfirmed.Code != http.StatusServiceUnavailable || !strings.Contains(unconfirmed.Body.String(), CodeUseUnavailable) {
		t.Fatalf("entry with an unconfirmed ledger write = %d (%s), want 503 %s", unconfirmed.Code, unconfirmed.Body.String(), CodeUseUnavailable)
	}
	if strings.Contains(unconfirmed.Body.String(), "bearerToken") || strings.Contains(unconfirmed.Body.String(), "current") {
		t.Fatalf("unconfirmed issuance leaked credential data: %s", unconfirmed.Body.String())
	}
	if cluster.requestCount(http.MethodPatch) != patches+1 {
		t.Fatalf("PATCH requests = %d, want exactly one after the committed ledger write", cluster.requestCount(http.MethodPatch))
	}
	cluster.mu.Lock()
	cluster.commitThenFail = 0
	cluster.retryAfter = ""
	cluster.mu.Unlock()

	replay := httptest.NewRecorder()
	handler.ServeHTTP(replay, peerRequest(t, matchingRequest()))
	if replay.Code != http.StatusConflict || !strings.Contains(replay.Body.String(), CodeAttemptClosed) {
		t.Fatalf("replay after recovery = %d (%s), want 409 %s", replay.Code, replay.Body.String(), CodeAttemptClosed)
	}
	if strings.Contains(replay.Body.String(), "bearerToken") || strings.Contains(replay.Body.String(), "current") {
		t.Fatalf("replay after recovery leaked credential data: %s", replay.Body.String())
	}
}
