package credential

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	notification "github.com/tsic404/kos-notification/pkg/notification"
)

const (
	// AccessSecretName is the hosted-side Secret carrying the dedicated
	// credential-record access document (ADM-C-54).
	AccessSecretName = "kosd-credential-record-access"
	// AccessFileName is the sole key in AccessSecretName.
	AccessFileName = "access.json"
	// AccessDirectory is the fixed read-only mount of that Secret.
	AccessDirectory = "/var/run/kosd/credential-records"
	// InstallationUIDAnnotation marks records that belong to one installation
	// on the managed side (ADM-C-54).
	InstallationUIDAnnotation = "kos.tsic.top/installation-uid"
)

var (
	// ErrStoreUnavailable reports that the external credential store cannot
	// serve an operation right now. Callers map it to the stable 503 codes.
	ErrStoreUnavailable = errors.New("credential store unavailable")
	// ErrWriteUnconfirmed reports a write whose result the managed API did not
	// confirm; callers must not claim it had no side effect.
	ErrWriteUnconfirmed = fmt.Errorf("%w: write result unconfirmed", ErrStoreUnavailable)
)

// ChannelStore is the credential store interface the control plane writes
// channels through. Both the in-cluster store and the dedicated external store
// implement it.
type ChannelStore interface {
	notification.CredentialStore
	PutRevision(ctx context.Context, channel, credential string) (int64, notification.Restore, error)
	Stored(ctx context.Context, channel string) (string, int64, bool, error)
}

// SecretReader reports whether a channel has a stored credential (NOTIFY-C-5).
type SecretReader interface {
	Secret(ctx context.Context, channel string) (string, bool, error)
}

// AccessProvider reads and validates the ADM-C-54 access document before every
// operation and pins the fixed connection and identity fields from the first
// valid document it sees.
type AccessProvider struct {
	Dir string
	Now func() time.Time

	mu     sync.Mutex
	pinned *accessConfig
}

type accessConfig struct {
	schemaVersion          int
	installationUID        string
	managedClusterUID      string
	namespace              string
	namespaceUID           string
	credentialSecretUID    string
	attemptLedgerSecretUID string
	serviceAccountUID      string
	server                 string
	caBundle               string
	token                  string
	expiresAt              time.Time
}

type credentialRecordView struct {
	credential string
	revision   int64
}

// NewAccessProvider builds a reader for the fixed access directory.
func NewAccessProvider(dir string) *AccessProvider {
	if dir == "" {
		dir = AccessDirectory
	}
	return &AccessProvider{Dir: dir, Now: time.Now}
}

func (p *AccessProvider) now() time.Time {
	if p != nil && p.Now != nil {
		return p.Now()
	}
	return time.Now()
}

// Prime pins the fixed fields from a valid access document present at process
// start. A missing or malformed document leaves pinning to the first operation
// that sees a valid one.
func (p *AccessProvider) Prime() {
	if p == nil {
		return
	}
	data, err := os.ReadFile(filepath.Join(p.Dir, AccessFileName))
	if err != nil {
		return
	}
	config, err := decodeAccessDocument(data)
	if err != nil {
		return
	}
	p.mu.Lock()
	if p.pinned == nil {
		copy := config
		p.pinned = &copy
	}
	p.mu.Unlock()
}

// snapshot reads one complete access document for one operation. Any missing,
// malformed, expired or identity-changing document makes the operation
// unavailable instead of falling back to an older token.
func (p *AccessProvider) snapshot() (accessConfig, error) {
	if p == nil {
		return accessConfig{}, unavailable("access provider is not configured")
	}
	data, err := os.ReadFile(filepath.Join(p.Dir, AccessFileName))
	if err != nil {
		return accessConfig{}, unavailable("read the credential access document")
	}
	config, err := decodeAccessDocument(data)
	if err != nil {
		return accessConfig{}, unavailable("validate the credential access document")
	}
	p.mu.Lock()
	if p.pinned == nil {
		copy := config
		p.pinned = &copy
	} else if !sameFixedAccessFields(*p.pinned, config) {
		p.mu.Unlock()
		return accessConfig{}, unavailable("the credential access identity changed")
	}
	p.mu.Unlock()
	if !p.now().Before(config.expiresAt) {
		return accessConfig{}, unavailable("the credential access token is expired")
	}
	return config, nil
}

func sameFixedAccessFields(left, right accessConfig) bool {
	return left.schemaVersion == right.schemaVersion &&
		left.installationUID == right.installationUID &&
		left.managedClusterUID == right.managedClusterUID &&
		left.namespace == right.namespace &&
		left.namespaceUID == right.namespaceUID &&
		left.credentialSecretUID == right.credentialSecretUID &&
		left.attemptLedgerSecretUID == right.attemptLedgerSecretUID &&
		left.serviceAccountUID == right.serviceAccountUID &&
		left.server == right.server &&
		left.caBundle == right.caBundle
}

func unavailable(message string) error {
	return fmt.Errorf("%w: %s", ErrStoreUnavailable, message)
}

func writeFailed(err error) error {
	if confirmedWriteRejection(err) {
		return unavailable("the credential record write was refused")
	}
	return fmt.Errorf("%w: the credential record write was not confirmed", ErrWriteUnconfirmed)
}

func confirmedWriteRejection(err error) bool {
	return apierrors.IsConflict(err) || apierrors.IsForbidden(err) || apierrors.IsNotFound(err) ||
		apierrors.IsUnauthorized(err) || apierrors.IsInvalid(err) || apierrors.IsBadRequest(err) ||
		apierrors.IsMethodNotSupported(err) || apierrors.IsAlreadyExists(err)
}

func decodeAccessDocument(data []byte) (accessConfig, error) {
	fields, err := decodeStrictObject(data)
	if err != nil {
		return accessConfig{}, err
	}
	expected := []string{
		"schemaVersion", "installationUid", "managedClusterUid", "namespace", "namespaceUid",
		"credentialSecretUid", "attemptLedgerSecretUid", "serviceAccountUid", "server", "caBundle",
		"token", "expiresAt",
	}
	if len(fields) != len(expected) {
		return accessConfig{}, errors.New("the access document must carry exactly the agreed fields")
	}
	for _, name := range expected {
		if _, ok := fields[name]; !ok {
			return accessConfig{}, fmt.Errorf("the access document misses %s", name)
		}
	}
	schemaVersion, err := decodeStrictInt(fields["schemaVersion"])
	if err != nil || schemaVersion != 1 {
		return accessConfig{}, errors.New("the access document schemaVersion must be 1")
	}
	values := make(map[string]string, len(expected))
	for _, name := range expected[1:] {
		value, err := decodeStrictString(fields[name])
		if err != nil || value == "" {
			return accessConfig{}, fmt.Errorf("the access document field %s must be a non-empty string", name)
		}
		values[name] = value
	}
	if values["namespace"] != "kos-credentials-"+values["installationUid"] {
		return accessConfig{}, errors.New("the access document namespace does not match the installation")
	}
	if strings.ContainsAny(values["token"], " \t\r\n") {
		return accessConfig{}, errors.New("the access document token carries whitespace")
	}
	server, err := validateAccessServer(values["server"])
	if err != nil {
		return accessConfig{}, err
	}
	if !validCertificateBundle(values["caBundle"]) {
		return accessConfig{}, errors.New("the access document caBundle carries no usable CA")
	}
	expiresAt, err := time.Parse(time.RFC3339, values["expiresAt"])
	if err != nil {
		return accessConfig{}, errors.New("the access document expiresAt is not RFC 3339")
	}
	return accessConfig{
		schemaVersion:          schemaVersion,
		installationUID:        values["installationUid"],
		managedClusterUID:      values["managedClusterUid"],
		namespace:              values["namespace"],
		namespaceUID:           values["namespaceUid"],
		credentialSecretUID:    values["credentialSecretUid"],
		attemptLedgerSecretUID: values["attemptLedgerSecretUid"],
		serviceAccountUID:      values["serviceAccountUid"],
		server:                 server,
		caBundle:               values["caBundle"],
		token:                  values["token"],
		expiresAt:              expiresAt,
	}, nil
}

func validateAccessServer(raw string) (string, error) {
	parsed, err := url.Parse(raw)
	if err != nil || !parsed.IsAbs() || parsed.Scheme != "https" || parsed.Host == "" ||
		parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.Opaque != "" || parsed.ForceQuery {
		return "", errors.New("the access document server must be an absolute HTTPS API URL")
	}
	if strings.TrimSpace(raw) != raw || strings.ContainsAny(raw, "\r\n\t") {
		return "", errors.New("the access document server carries whitespace")
	}
	return raw, nil
}

func validCertificateBundle(raw string) bool {
	pool := x509.NewCertPool()
	return pool.AppendCertsFromPEM([]byte(raw))
}

// decodeStrictObject parses a UTF-8 JSON object and rejects duplicate keys,
// unknown trailing values and non-object roots.
func decodeStrictObject(data []byte) (map[string]json.RawMessage, error) {
	if !utf8.Valid(data) {
		return nil, errors.New("the JSON document is not UTF-8")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	token, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	delim, ok := token.(json.Delim)
	if !ok || delim != '{' {
		return nil, errors.New("the JSON document is not an object")
	}
	fields := map[string]json.RawMessage{}
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return nil, err
		}
		key, ok := token.(string)
		if !ok {
			return nil, errors.New("the JSON object key is not a string")
		}
		if _, duplicate := fields[key]; duplicate {
			return nil, fmt.Errorf("duplicate JSON key %q", key)
		}
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			return nil, err
		}
		fields[key] = raw
	}
	token, err = decoder.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := token.(json.Delim); !ok || delim != '}' {
		return nil, errors.New("the JSON object is not closed")
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("the JSON document carries trailing content")
	}
	return fields, nil
}

func decodeStrictString(raw json.RawMessage) (string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '"' {
		return "", errors.New("the JSON value is not a string")
	}
	var value string
	if err := json.Unmarshal(trimmed, &value); err != nil {
		return "", err
	}
	return value, nil
}

func decodeStrictInt(raw json.RawMessage) (int, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] == '"' || bytes.Equal(trimmed, []byte("null")) {
		return 0, errors.New("the JSON value is not an integer")
	}
	var value int
	if err := json.Unmarshal(trimmed, &value); err != nil {
		return 0, err
	}
	return value, nil
}

func decodeStrictInt64(raw json.RawMessage) (int64, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] == '"' || bytes.Equal(trimmed, []byte("null")) {
		return 0, errors.New("the JSON value is not an integer")
	}
	var value int64
	if err := json.Unmarshal(trimmed, &value); err != nil {
		return 0, err
	}
	return value, nil
}

func decodeExternalCredentialRecord(raw []byte) (credentialRecordView, error) {
	fields, err := decodeStrictObject(raw)
	if err != nil {
		return credentialRecordView{}, err
	}
	for name := range fields {
		if name != "format" && name != "revision" && name != "credential" {
			return credentialRecordView{}, fmt.Errorf("unknown credential record field %s", name)
		}
	}
	formatRaw, ok := fields["format"]
	if !ok {
		return credentialRecordView{}, errors.New("the credential record misses format")
	}
	format, err := decodeStrictString(formatRaw)
	if err != nil || format != credentialRecordFormat {
		return credentialRecordView{}, errors.New("the credential record format is not recognised")
	}
	revisionRaw, ok := fields["revision"]
	if !ok {
		return credentialRecordView{}, errors.New("the credential record misses revision")
	}
	revision, err := decodeStrictInt64(revisionRaw)
	if err != nil || revision < 0 {
		return credentialRecordView{}, errors.New("the credential record revision is invalid")
	}
	credential := ""
	if credentialRaw, present := fields["credential"]; present {
		value, err := decodeStrictString(credentialRaw)
		if err != nil || value == "" {
			return credentialRecordView{}, errors.New("the credential record credential is invalid")
		}
		if !json.Valid([]byte(value)) {
			return credentialRecordView{}, errors.New("the credential record credential is not valid JSON")
		}
		if _, configured, err := normalizeStoredCredential(value); err != nil || !configured {
			return credentialRecordView{}, errors.New("the credential record credential is not a webhook auth object")
		}
		credential = value
	}
	return credentialRecordView{credential: credential, revision: revision}, nil
}

type expiringTransport struct {
	next      http.RoundTripper
	expiresAt time.Time
	now       func() time.Time
}

func (t *expiringTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	now := time.Now()
	if t.now != nil {
		now = t.now()
	}
	if !now.Before(t.expiresAt) {
		return nil, unavailable("the credential access token is expired")
	}
	return t.next.RoundTrip(request)
}

// recordClient issues the two record operations over a REST client whose
// request retry ceiling is zero. client-go otherwise replays a PATCH that
// answered with a Retry-After 5xx; a credential or ledger write whose result
// is unknown must reach the caller unconfirmed instead of being sent twice
// (KOSD-C-140 external credentials).
type recordClient struct {
	rest rest.Interface
}

func (c *recordClient) getSecret(ctx context.Context, namespace, name string) (*corev1.Secret, error) {
	secret := &corev1.Secret{}
	err := c.rest.Get().
		Namespace(namespace).Resource("secrets").Name(name).
		MaxRetries(0).Do(ctx).Into(secret)
	return secret, err
}

func (c *recordClient) patchSecret(ctx context.Context, namespace, name string, patch []byte) (*corev1.Secret, error) {
	secret := &corev1.Secret{}
	err := c.rest.Patch(types.MergePatchType).
		Namespace(namespace).Resource("secrets").Name(name).
		MaxRetries(0).Body(patch).Do(ctx).Into(secret)
	return secret, err
}

func (p *AccessProvider) client(config accessConfig) (*recordClient, error) {
	restConfig := &rest.Config{
		Host:        config.server,
		BearerToken: config.token,
		TLSClientConfig: rest.TLSClientConfig{
			CAData: []byte(config.caBundle),
		},
		QPS:   controlPlaneQPS,
		Burst: controlPlaneBurst,
	}
	restConfig.WrapTransport = func(next http.RoundTripper) http.RoundTripper {
		return &expiringTransport{next: next, expiresAt: config.expiresAt, now: p.Now}
	}
	kube, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return nil, unavailable("build the credential record client")
	}
	return &recordClient{rest: kube.CoreV1().RESTClient()}, nil
}

const (
	controlPlaneQPS   = 50
	controlPlaneBurst = 100
)

func (p *AccessProvider) operation() (accessConfig, *recordClient, error) {
	config, err := p.snapshot()
	if err != nil {
		return accessConfig{}, nil, err
	}
	kube, err := p.client(config)
	if err != nil {
		return accessConfig{}, nil, err
	}
	return config, kube, nil
}

func verifyRecordSecret(secret *corev1.Secret, expectedUID, expectedName string, config accessConfig) error {
	if secret == nil || secret.Name != expectedName || secret.Namespace != config.namespace {
		return unavailable("the credential record does not match the access document")
	}
	if secret.Type != "" && secret.Type != corev1.SecretTypeOpaque {
		return unavailable("the credential record is not an Opaque Secret")
	}
	if string(secret.UID) != expectedUID {
		return unavailable("the credential record UID does not match the access document")
	}
	if secret.Annotations[InstallationUIDAnnotation] != config.installationUID {
		return unavailable("the credential record belongs to another installation")
	}
	return nil
}

func (p *AccessProvider) readCredentialRecord(ctx context.Context, config accessConfig, kube *recordClient) (*corev1.Secret, map[string]credentialRecordView, map[string][]byte, error) {
	secret, err := kube.getSecret(ctx, config.namespace, CredentialSecret)
	if err != nil {
		return nil, nil, nil, unavailable("read the channel credential record")
	}
	if err := verifyRecordSecret(secret, config.credentialSecretUID, CredentialSecret, config); err != nil {
		return nil, nil, nil, err
	}
	records := make(map[string]credentialRecordView, len(secret.Data))
	raws := make(map[string][]byte, len(secret.Data))
	for channel, raw := range secret.Data {
		if channel == "" || len(raw) == 0 {
			return nil, nil, nil, unavailable("the channel credential record carries an illegal entry")
		}
		record, err := decodeExternalCredentialRecord(raw)
		if err != nil {
			return nil, nil, nil, unavailable("the channel credential record carries an illegal value")
		}
		records[channel] = record
		raws[channel] = append([]byte(nil), raw...)
	}
	return secret, records, raws, nil
}

func credentialRecordPatch(channel, value, uid, resourceVersion string) ([]byte, error) {
	data := map[string]any{channel: nil}
	if value != "" {
		data[channel] = base64.StdEncoding.EncodeToString([]byte(value))
	}
	metadata := map[string]any{"resourceVersion": resourceVersion}
	if uid != "" {
		metadata["uid"] = uid
	}
	return json.Marshal(map[string]any{"metadata": metadata, "data": data})
}

// ExternalCredentials is the dedicated external credential-record client. It
// uses its own managed-side ServiceAccount access document and never reads or
// writes the control plane's own credential Secret (KOSD-C-140, ADM-C-54).
type ExternalCredentials struct {
	Provider *AccessProvider
}

// NewExternalCredentials builds the dedicated client over one access directory.
func NewExternalCredentials(dir string) *ExternalCredentials {
	return &ExternalCredentials{Provider: NewAccessProvider(dir)}
}

// Ledger builds the attempt ledger over the same access provider so both record
// operations pin the same fixed access identity.
func (c *ExternalCredentials) Ledger() *ExternalLedger {
	return &ExternalLedger{Provider: c.Provider}
}

// Prime pins the access identity present when the process starts.
func (c *ExternalCredentials) Prime() {
	if c != nil && c.Provider != nil {
		c.Provider.Prime()
	}
}

func (c *ExternalCredentials) operation() (accessConfig, *recordClient, error) {
	if c == nil || c.Provider == nil {
		return accessConfig{}, nil, unavailable("the external credential client is not configured")
	}
	return c.Provider.operation()
}

// Put implements notification.CredentialStore.
func (c *ExternalCredentials) Put(ctx context.Context, channel string, credential notification.Credential) (notification.Restore, error) {
	_, restore, err := c.PutRevision(ctx, channel, credential.Reveal())
	return restore, err
}

// Configured implements notification.CredentialStore.
func (c *ExternalCredentials) Configured(ctx context.Context, channel string) (bool, error) {
	credential, _, exists, err := c.Stored(ctx, channel)
	return exists && credential != "", err
}

// Stored reads one channel's record and validates the whole record shape.
func (c *ExternalCredentials) Stored(ctx context.Context, channel string) (string, int64, bool, error) {
	config, kube, err := c.operation()
	if err != nil {
		return "", 0, false, err
	}
	_, records, _, err := c.Provider.readCredentialRecord(ctx, config, kube)
	if err != nil {
		return "", 0, false, err
	}
	record, exists := records[channel]
	if !exists {
		return "", 0, false, nil
	}
	return record.credential, record.revision, true, nil
}

// PutRevision writes only the target channel key, conditioned on the UID and
// resourceVersion read from the record. It never creates or recreates the
// record Secret (KOSD-C-140).
func (c *ExternalCredentials) PutRevision(ctx context.Context, channel, credential string) (int64, notification.Restore, error) {
	if channel == "" {
		return 0, nil, errors.New("credential store: channel name is empty")
	}
	config, kube, err := c.operation()
	if err != nil {
		return 0, nil, err
	}
	secret, records, raws, err := c.Provider.readCredentialRecord(ctx, config, kube)
	if err != nil {
		return 0, nil, err
	}
	previous, existed := records[channel]
	if existed && credential == previous.credential {
		return previous.revision, func(context.Context) error { return nil }, nil
	}
	revision := int64(0)
	if existed {
		if previous.revision == math.MaxInt64 {
			return 0, nil, unavailable("the channel credential revision cannot be incremented")
		}
		revision = previous.revision + 1
	} else if credential != "" {
		revision = 1
	}
	if !existed && credential == "" {
		return 0, func(context.Context) error { return nil }, nil
	}
	encoded, err := encodeCredentialRecord(credential, revision)
	if err != nil {
		return 0, nil, unavailable("encode the channel credential record")
	}
	patch, err := credentialRecordPatch(channel, string(encoded), string(secret.UID), secret.ResourceVersion)
	if err != nil {
		return 0, nil, unavailable("encode the channel credential update")
	}
	updated, err := kube.patchSecret(ctx, config.namespace, CredentialSecret, patch)
	if err != nil {
		return 0, nil, writeFailed(err)
	}
	if updated != nil && updated.UID != "" && string(updated.UID) != config.credentialSecretUID {
		return 0, nil, fmt.Errorf("%w: the channel credential record UID changed during the write", ErrWriteUnconfirmed)
	}
	previousRaw := append([]byte(nil), raws[channel]...)
	return revision, c.restoreFunc(channel, encoded, previousRaw, existed), nil
}

func (c *ExternalCredentials) restoreFunc(channel string, encoded, previousRaw []byte, existed bool) notification.Restore {
	return func(ctx context.Context) error {
		config, kube, err := c.operation()
		if err != nil {
			return err
		}
		secret, _, raws, err := c.Provider.readCredentialRecord(ctx, config, kube)
		if err != nil {
			return err
		}
		current, present := raws[channel]
		if !present || !bytes.Equal(current, encoded) {
			return nil
		}
		value := ""
		if existed {
			if len(previousRaw) == 0 {
				return unavailable("the previous channel credential record is missing")
			}
			value = string(previousRaw)
		}
		patch, err := credentialRecordPatch(channel, value, string(secret.UID), secret.ResourceVersion)
		if err != nil {
			return unavailable("encode the channel credential restore")
		}
		updated, err := kube.patchSecret(ctx, config.namespace, CredentialSecret, patch)
		if err != nil {
			return writeFailed(err)
		}
		if updated != nil && updated.UID != "" && string(updated.UID) != config.credentialSecretUID {
			return fmt.Errorf("%w: the channel credential record UID changed during the restore", ErrWriteUnconfirmed)
		}
		return nil
	}
}

// ExternalLedger records issued attempts in the managed-side ledger Secret.
type ExternalLedger struct {
	Provider *AccessProvider
}

// NewExternalLedger builds the ledger over one access provider.
func NewExternalLedger(provider *AccessProvider) *ExternalLedger {
	return &ExternalLedger{Provider: provider}
}

func (l *ExternalLedger) operation() (accessConfig, *recordClient, error) {
	if l == nil || l.Provider == nil {
		return accessConfig{}, nil, unavailable("the external attempt ledger is not configured")
	}
	return l.Provider.operation()
}

// AttemptOwner implements Ledger. The external form records attempts under the
// activation identity its verified binding registers per enablement, so a
// disabled and re-enabled controller never inherits earlier consumed attempts
// (KOSD-C-140 external credentials).
func (l *ExternalLedger) AttemptOwner(binding Binding) (string, bool) {
	return binding.ActivationUID, validActivationUID(binding.ActivationUID)
}

func validAttemptKey(key string) bool {
	index := strings.IndexByte(key, '/')
	return index > 0 && index < len(key)-1 && validActivationUID(key[:index])
}

// validActivationUID accepts the canonical lowercase UUID form the binding
// registers for one enablement (KOSD-C-140 external credentials).
func validActivationUID(value string) bool {
	if len(value) != 36 {
		return false
	}
	for index := 0; index < len(value); index++ {
		character := value[index]
		switch index {
		case 8, 13, 18, 23:
			if character != '-' {
				return false
			}
		default:
			if !((character >= '0' && character <= '9') || (character >= 'a' && character <= 'f')) {
				return false
			}
		}
	}
	return true
}

func validAttemptExpiry(value string) bool {
	if !strings.HasSuffix(value, "Z") {
		return false
	}
	_, err := time.Parse(time.RFC3339, value)
	return err == nil
}

func readAttemptLedger(ctx context.Context, config accessConfig, kube *recordClient) (*corev1.Secret, map[string]string, error) {
	secret, err := kube.getSecret(ctx, config.namespace, AttemptLedger)
	if err != nil {
		return nil, nil, unavailable("read the attempt ledger")
	}
	if err := verifyRecordSecret(secret, config.attemptLedgerSecretUID, AttemptLedger, config); err != nil {
		return nil, nil, err
	}
	if len(secret.Data) != 1 {
		return nil, nil, unavailable("the attempt ledger must carry only the attempts key")
	}
	encoded, ok := secret.Data[AttemptLedgerKey]
	if !ok || len(encoded) == 0 {
		return nil, nil, unavailable("the attempt ledger misses its attempts key")
	}
	fields, err := decodeStrictObject(encoded)
	if err != nil {
		return nil, nil, unavailable("the attempt ledger is not a JSON object")
	}
	attempts := make(map[string]string, len(fields))
	for key, raw := range fields {
		if !validAttemptKey(key) {
			return nil, nil, unavailable("the attempt ledger carries an illegal key")
		}
		value, err := decodeStrictString(raw)
		if err != nil || !validAttemptExpiry(value) {
			return nil, nil, unavailable("the attempt ledger carries an illegal expiry")
		}
		attempts[key] = value
	}
	return secret, attempts, nil
}

func attemptLedgerPatch(encoded []byte, uid, resourceVersion string) ([]byte, error) {
	metadata := map[string]any{"resourceVersion": resourceVersion}
	if uid != "" {
		metadata["uid"] = uid
	}
	return json.Marshal(map[string]any{
		"metadata": metadata,
		"data":     map[string]any{AttemptLedgerKey: base64.StdEncoding.EncodeToString(encoded)},
	})
}

// Consumed implements Ledger over the managed-side ledger without
// writing it.
func (l *ExternalLedger) Consumed(ctx context.Context, activationUID, attemptID string) (bool, error) {
	if !validActivationUID(activationUID) || attemptID == "" {
		return false, unavailable("the attempt identity is incomplete")
	}
	config, kube, err := l.operation()
	if err != nil {
		return false, err
	}
	_, attempts, err := readAttemptLedger(ctx, config, kube)
	if err != nil {
		return false, err
	}
	_, exists := attempts[activationUID+"/"+attemptID]
	return exists, nil
}

// Claim implements Ledger. The stored value is the successful issuance's
// expiresAt in UTC RFC 3339, and a missing or malformed ledger is unavailable
// rather than empty (KOSD-C-140).
func (l *ExternalLedger) Claim(ctx context.Context, activationUID, attemptID string, expiresAt time.Time) (bool, error) {
	if !validActivationUID(activationUID) || attemptID == "" {
		return false, unavailable("the attempt identity is incomplete")
	}
	config, kube, err := l.operation()
	if err != nil {
		return false, err
	}
	secret, attempts, err := readAttemptLedger(ctx, config, kube)
	if err != nil {
		return false, err
	}
	key := activationUID + "/" + attemptID
	if _, exists := attempts[key]; exists {
		return false, nil
	}
	attempts[key] = expiresAt.UTC().Format(time.RFC3339)
	encoded, err := json.Marshal(attempts)
	if err != nil {
		return false, unavailable("encode the attempt ledger")
	}
	patch, err := attemptLedgerPatch(encoded, string(secret.UID), secret.ResourceVersion)
	if err != nil {
		return false, unavailable("encode the attempt ledger update")
	}
	updated, err := kube.patchSecret(ctx, config.namespace, AttemptLedger, patch)
	if err != nil {
		return false, writeFailed(err)
	}
	if updated != nil && updated.UID != "" && string(updated.UID) != config.attemptLedgerSecretUID {
		return false, fmt.Errorf("%w: the attempt ledger UID changed during the write", ErrWriteUnconfirmed)
	}
	return true, nil
}

// ExternalChannels resolves cluster-scoped channels through the general
// managed client and their credentials through the dedicated external store.
type ExternalChannels struct {
	Dynamic     dynamic.Interface
	Credentials *ExternalCredentials
}

// Channel implements ChannelSource.
func (c ExternalChannels) Channel(ctx context.Context, uid string) (Channel, error) {
	if c.Dynamic == nil {
		return Channel{}, unavailable("the channel client is not configured")
	}
	return ClusterChannels{Dynamic: c.Dynamic}.Channel(ctx, uid)
}

// Stored implements ChannelSource over the dedicated credential-record client.
func (c ExternalChannels) Stored(ctx context.Context, name string) (string, int64, bool, error) {
	if c.Credentials == nil {
		return "", 0, false, unavailable("the external credential client is not configured")
	}
	credential, revision, exists, err := c.Credentials.Stored(ctx, name)
	if err != nil {
		return "", 0, exists, err
	}
	if _, present, err := normalizeStoredCredential(credential); err != nil {
		return "", 0, exists, unavailable("the stored channel credential is not a webhook auth object")
	} else if !present {
		return "", revision, exists, nil
	}
	return credential, revision, exists, nil
}

// ExternalSecretSource adapts ExternalChannels to the notification page's
// is-set projection (NOTIFY-C-5).
type ExternalSecretSource struct {
	Channels ExternalChannels
}

// Secret implements notification.SecretSource.
func (s ExternalSecretSource) Secret(ctx context.Context, channel string) (string, bool, error) {
	credential, _, exists, err := s.Channels.Stored(ctx, channel)
	if err != nil {
		return "", false, err
	}
	return credential, exists && credential != "", nil
}

var _ ChannelStore = (*ExternalCredentials)(nil)
var _ notification.SecretSource = ExternalSecretSource{}
var _ ChannelSource = ExternalChannels{}
