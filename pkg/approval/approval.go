// Package approval validates the shared-class delete approval list and carries
// the installation ledger and diagnostics written into the run registration
// (KOSD-C-125, KOSD-C-126, ADM-C-71).
package approval

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	// MaxJSONBytes bounds both the submitted file and the canonical argument.
	MaxJSONBytes = 65536

	CodeUnreadable           = "SharedDeleteApprovalUnreadable"
	CodeInvalid              = "SharedDeleteApprovalInvalid"
	CodeNamespaceDenied      = "SharedDeleteApprovalNamespaceDenied"
	CodeUnsupported          = "SharedDeleteApprovalUnsupported"
	CodePackageMismatch      = "SharedDeleteApprovalPackageMismatch"
	CodeControllerMismatch   = "SharedDeleteApprovalControllerMismatch"
	CodeNotDeclared          = "SharedDeleteApprovalNotDeclared"
	CodeNotServed            = "SharedDeleteApprovalNotServed"
	CodeClassDenied          = "SharedDeleteApprovalClassDenied"
	CodeExpired              = "SharedDeleteApprovalExpired"
	CodeMissing              = "SharedDeleteApprovalMissing"
	CodeUnverified           = "SharedDeleteApprovalUnverified"
	CodeRevisionGap          = "SharedDeleteApprovalRevisionGap"
	CodePermissionDenied     = "SharedDeletePermissionDenied"
	CodePermissionUnverified = "SharedDeletePermissionUnverified"

	// Run-registration ConfigMap keys. The existing controllers and bindings
	// keys remain owned by the controller-backend registration.
	RevisionKey    = "lastAcceptedRevision"
	EntriesKey     = "entries"
	StatesKey      = "approvalStates"
	BindingsKey    = "approvalBindings"
	DiagnosticsKey = "approvalDiagnostics"

	StatePending = "pending"
	StateActive  = "active"
	StateRetired = "retired"

	maxRevision int64 = 9223372036854775807
)

// Entry is one six-field approval entry (KOSD-C-125).
type Entry struct {
	Component     string `json:"component"`
	PackageDigest string `json:"packageDigest"`
	Controller    string `json:"controller"`
	Group         string `json:"group"`
	Resource      string `json:"resource"`
	Namespace     string `json:"namespace"`
}

// Input is the object passed to authorize-reads by the installation command.
type Input struct {
	Revision string  `json:"revision"`
	Entries  []Entry `json:"entries"`
}

// Binding records one effective approval bound to an enabled controller
// backend (KOSD-C-125, KOSD-C-127).
type Binding struct {
	Entry          Entry  `json:"entry"`
	Revision       string `json:"revision"`
	ComponentUID   string `json:"componentUID"`
	PackageDigest  string `json:"packageDigest"`
	Controller     string `json:"controller"`
	ServiceAccount string `json:"serviceAccount"`
	// ServiceAccountUID identifies the exact account instance this enablement
	// was bound to; a same-name account recreated under a new UID is not the
	// same enablement (KOSD-C-125, KOSD-C-127).
	ServiceAccountUID string `json:"serviceAccountUID"`
	Namespace         string `json:"namespace"`
	Enabled           bool   `json:"enabled"`
	// StopConfirmed records that the old workload was observed terminated
	// before its Deployment object was removed (KOSD-C-111, KOSD-C-127).
	StopConfirmed bool `json:"stopConfirmed,omitempty"`
}

// Ledger is the installation-level approval ledger.
type Ledger struct {
	LastAcceptedRevision string
	Entries              []Entry
	States               map[string]string
	Bindings             []Binding
}

// Diagnostic is one KOSD-C-126 approval diagnostic entry.
type Diagnostic struct {
	Revision               string `json:"revision"`
	Code                   string `json:"code"`
	Component              string `json:"component"`
	ComponentUID           string `json:"componentUID"`
	RequestedPackageDigest string `json:"requestedPackageDigest"`
	ObservedPackageDigest  string `json:"observedPackageDigest"`
	Controller             string `json:"controller"`
	Group                  string `json:"group"`
	Resource               string `json:"resource"`
	Namespace              string `json:"namespace"`
	Verb                   string `json:"verb"`
	ServiceAccount         string `json:"serviceAccount"`
	ObservedAt             string `json:"observedAt"`
}

// CodeError attaches one ADM-C-71 / KOSD-C-126 code to an error.
func CodeError(code, detail string) error {
	if detail == "" {
		return errors.New(code)
	}
	return fmt.Errorf("%s: %s", code, detail)
}

// ParseFile strictly parses and validates one approval file (KOSD-C-125).
func ParseFile(data []byte) ([]Entry, error) {
	if len(data) > MaxJSONBytes {
		return nil, CodeError(CodeInvalid, "approval file exceeds 65536 bytes")
	}
	if !utf8.Valid(data) {
		return nil, CodeError(CodeInvalid, "approval file is not UTF-8")
	}
	value, err := parseStrictJSON(data)
	if err != nil {
		return nil, CodeError(CodeInvalid, err.Error())
	}
	list, ok := value.([]any)
	if !ok {
		return nil, CodeError(CodeInvalid, "approval file must be a JSON array")
	}
	entries, err := entriesFromValue(list)
	if err != nil {
		return nil, CodeError(CodeInvalid, err.Error())
	}
	return CanonicalEntries(entries), nil
}

// ParseStartup strictly parses the ADM-C-71 argument given to authorize-reads.
// An absent argument is represented by the caller as nil, not by this parser.
func ParseStartup(raw string) (*Input, error) {
	if len(raw) > MaxJSONBytes {
		return nil, CodeError(CodeInvalid, "approval argument exceeds 65536 bytes")
	}
	if !utf8.ValidString(raw) {
		return nil, CodeError(CodeInvalid, "approval argument is not UTF-8")
	}
	value, err := parseStrictJSON([]byte(raw))
	if err != nil {
		return nil, CodeError(CodeInvalid, err.Error())
	}
	object, ok := value.(map[string]any)
	if !ok {
		return nil, CodeError(CodeInvalid, "approval argument must be a JSON object")
	}
	if len(object) != 2 {
		return nil, CodeError(CodeInvalid, "approval argument must carry only revision and entries")
	}
	revision, ok := object["revision"].(string)
	if !ok || !ValidRevision(revision) {
		return nil, CodeError(CodeInvalid, "revision must be a canonical decimal between 1 and 9223372036854775807")
	}
	list, ok := object["entries"].([]any)
	if !ok {
		return nil, CodeError(CodeInvalid, "entries must be a JSON array")
	}
	entries, err := entriesFromValue(list)
	if err != nil {
		return nil, CodeError(CodeInvalid, err.Error())
	}
	input := &Input{Revision: revision, Entries: CanonicalEntries(entries)}
	canonical, err := CanonicalInput(*input)
	if err != nil {
		return nil, CodeError(CodeInvalid, err.Error())
	}
	if len(canonical) > MaxJSONBytes {
		return nil, CodeError(CodeInvalid, "canonical approval argument exceeds 65536 bytes")
	}
	return input, nil
}

// ValidateNamespaceScope accepts only namespaces allocated to the installation.
func ValidateNamespaceScope(entries []Entry, namespace string, applications []string) error {
	allowed := map[string]bool{}
	if namespace != "" {
		allowed[namespace] = true
	}
	for _, application := range applications {
		allowed[application] = true
	}
	for _, entry := range entries {
		if !allowed[entry.Namespace] {
			return CodeError(CodeNamespaceDenied, fmt.Sprintf("namespace %q is outside the installation scope", entry.Namespace))
		}
	}
	return nil
}

// ValidateEntryFields checks one entry's six field values.
func ValidateEntryFields(entry Entry) error {
	for _, field := range []struct{ name, value string }{
		{"component", entry.Component},
		{"packageDigest", entry.PackageDigest},
		{"controller", entry.Controller},
		{"group", entry.Group},
		{"resource", entry.Resource},
		{"namespace", entry.Namespace},
	} {
		if field.value == "" {
			return fmt.Errorf("%s is required", field.name)
		}
	}
	if problems := validation.IsDNS1123Subdomain(entry.Component); len(problems) > 0 {
		return fmt.Errorf("component is not a DNS subdomain: %s", problems[0])
	}
	if !validPackageDigest(entry.PackageDigest) {
		return errors.New("packageDigest must be sha256 followed by 64 lowercase hex characters")
	}
	if strings.ContainsAny(entry.Controller, "*/") || strings.IndexFunc(entry.Controller, unicode.IsSpace) >= 0 {
		return errors.New("controller must be an exact identifier without whitespace, wildcard or slash")
	}
	for _, r := range entry.Controller {
		if unicode.IsControl(r) {
			return errors.New("controller must not carry control characters")
		}
	}
	if problems := validation.IsDNS1123Subdomain(entry.Group); len(problems) > 0 {
		return fmt.Errorf("group is not a DNS subdomain: %s", problems[0])
	}
	if problems := validation.IsDNS1035Label(entry.Resource); len(problems) > 0 {
		return fmt.Errorf("resource is not a plural resource name: %s", problems[0])
	}
	if problems := validation.IsDNS1123Label(entry.Namespace); len(problems) > 0 {
		return fmt.Errorf("namespace is not a DNS label: %s", problems[0])
	}
	return nil
}

func validPackageDigest(value string) bool {
	if !strings.HasPrefix(value, "sha256:") || len(value) != len("sha256:")+64 {
		return false
	}
	for _, r := range value[len("sha256:"):] {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f')) {
			return false
		}
	}
	return true
}

// ValidRevision reports whether revision is a canonical positive decimal
// integer accepted by the startup argument.
func ValidRevision(revision string) bool {
	if revision == "" || revision[0] == '0' {
		return false
	}
	for _, r := range revision {
		if r < '0' || r > '9' {
			return false
		}
	}
	value, err := strconv.ParseInt(revision, 10, 64)
	return err == nil && value > 0 && value <= maxRevision
}

// ValidLedgerRevision accepts the startup form plus the initial empty "0".
func ValidLedgerRevision(revision string) bool {
	return revision == "0" || ValidRevision(revision)
}

// NextRevision returns revision+1, refusing a missing or overflowing value.
func NextRevision(revision string) (string, error) {
	if !ValidLedgerRevision(revision) {
		return "", fmt.Errorf("invalid approval revision %q", revision)
	}
	value, err := strconv.ParseInt(revision, 10, 64)
	if err != nil || value >= maxRevision {
		return "", fmt.Errorf("approval revision %q cannot advance", revision)
	}
	return strconv.FormatInt(value+1, 10), nil
}

// CanonicalEntries returns a sorted copy ordered by the six-field tuple.
func CanonicalEntries(entries []Entry) []Entry {
	out := append([]Entry(nil), entries...)
	sort.Slice(out, func(left, right int) bool {
		return EntryLess(out[left], out[right])
	})
	return out
}

// EntryLess orders entries by the six-field UTF-8 byte tuple.
func EntryLess(left, right Entry) bool {
	leftFields := []string{left.Component, left.PackageDigest, left.Controller, left.Group, left.Resource, left.Namespace}
	rightFields := []string{right.Component, right.PackageDigest, right.Controller, right.Group, right.Resource, right.Namespace}
	for index := range leftFields {
		if leftFields[index] != rightFields[index] {
			return leftFields[index] < rightFields[index]
		}
	}
	return false
}

// CanonicalKey returns the canonical JSON text of one entry.
func (e Entry) CanonicalKey() string {
	encoded, _ := canonicalJSON(e)
	return encoded
}

// CanonicalJSON serializes one input without whitespace or trailing newline.
func CanonicalInput(input Input) (string, error) {
	if !ValidRevision(input.Revision) {
		return "", fmt.Errorf("revision must be a canonical decimal between 1 and 9223372036854775807")
	}
	seen := make(map[string]bool, len(input.Entries))
	for _, entry := range input.Entries {
		if err := ValidateEntryFields(entry); err != nil {
			return "", err
		}
		key := entry.CanonicalKey()
		if seen[key] {
			return "", errors.New("duplicate approval entry")
		}
		seen[key] = true
	}
	canonical := Input{Revision: input.Revision, Entries: CanonicalEntries(input.Entries)}
	if canonical.Entries == nil {
		canonical.Entries = []Entry{}
	}
	return canonicalJSON(canonical)
}

// EntriesJSON serializes the sorted entry array, always as [] when empty.
func EntriesJSON(entries []Entry) (string, error) {
	canonical := CanonicalEntries(entries)
	if canonical == nil {
		canonical = []Entry{}
	}
	return canonicalJSON(canonical)
}

// EntriesEqual compares two entry lists after canonical ordering.
func EntriesEqual(left, right []Entry) bool {
	left = CanonicalEntries(left)
	right = CanonicalEntries(right)
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

// InitialLedger returns the revision 0 empty ledger.
func InitialLedger() *Ledger {
	return &Ledger{LastAcceptedRevision: "0", Entries: []Entry{}, States: map[string]string{}, Bindings: []Binding{}}
}

// ParseLedger reads the ledger keys from the run-registration ConfigMap data.
// present is false when the old release has no ledger; a malformed present
// ledger returns an error and must be surfaced as invalid, never overwritten.
func ParseLedger(data map[string]string) (*Ledger, bool, error) {
	_, hasRevision := data[RevisionKey]
	_, hasEntries := data[EntriesKey]
	if !hasRevision && !hasEntries {
		for _, key := range []string{StatesKey, BindingsKey, DiagnosticsKey} {
			if _, found := data[key]; found {
				return nil, true, errors.New("approval ledger is incomplete")
			}
		}
		return nil, false, nil
	}
	if !hasRevision || !hasEntries {
		return nil, true, errors.New("approval ledger is incomplete")
	}
	ledger := &Ledger{LastAcceptedRevision: data[RevisionKey]}
	if !ValidLedgerRevision(ledger.LastAcceptedRevision) {
		return nil, true, fmt.Errorf("invalid lastAcceptedRevision %q", ledger.LastAcceptedRevision)
	}
	entries, err := parseStoredEntries([]byte(data[EntriesKey]))
	if err != nil {
		return nil, true, err
	}
	ledger.Entries = entries
	statesRaw, ok := data[StatesKey]
	if !ok {
		return nil, true, errors.New("approval entry states are missing")
	}
	statesValue, err := parseStrictJSON([]byte(statesRaw))
	if err != nil {
		return nil, true, fmt.Errorf("decode approval entry states: %w", err)
	}
	statesObject, ok := statesValue.(map[string]any)
	if !ok {
		return nil, true, errors.New("approval entry states must be a JSON object")
	}
	ledger.States = map[string]string{}
	for key, value := range statesObject {
		state, ok := value.(string)
		if !ok || !validState(state) {
			return nil, true, fmt.Errorf("invalid approval entry state for %q", key)
		}
		if _, err := parseEntryObjectKey(key); err != nil {
			return nil, true, err
		}
		ledger.States[key] = state
	}
	seen := map[string]bool{}
	for _, entry := range ledger.Entries {
		key := entry.CanonicalKey()
		if seen[key] {
			return nil, true, errors.New("approval ledger carries a duplicate entry")
		}
		seen[key] = true
		if _, ok := ledger.States[key]; !ok {
			return nil, true, errors.New("approval ledger is missing an entry state")
		}
	}
	if ledger.LastAcceptedRevision == "0" && (len(ledger.Entries) != 0 || len(ledger.States) != 0) {
		return nil, true, errors.New("revision 0 must carry an empty approval ledger")
	}
	bindingsRaw, ok := data[BindingsKey]
	if !ok {
		return nil, true, errors.New("approval bindings are missing")
	}
	bindingsValue, err := parseStrictJSON([]byte(bindingsRaw))
	if err != nil {
		return nil, true, fmt.Errorf("decode approval bindings: %w", err)
	}
	bindingsList, ok := bindingsValue.([]any)
	if !ok {
		return nil, true, errors.New("approval bindings must be a JSON array")
	}
	for _, item := range bindingsList {
		object, ok := item.(map[string]any)
		if !ok {
			return nil, true, errors.New("approval binding must be an object")
		}
		var binding Binding
		raw, _ := json.Marshal(object)
		if err := json.Unmarshal(raw, &binding); err != nil {
			return nil, true, fmt.Errorf("decode approval binding: %w", err)
		}
		if err := ValidateEntryFields(binding.Entry); err != nil {
			return nil, true, fmt.Errorf("invalid approval binding entry: %w", err)
		}
		if !ValidRevision(binding.Revision) {
			return nil, true, errors.New("approval binding has an invalid revision")
		}
		if len(ledger.Entries) == 0 && binding.Enabled && ledger.LastAcceptedRevision == "0" {
			return nil, true, errors.New("revision 0 cannot carry an enabled approval binding")
		}
		ledger.Bindings = append(ledger.Bindings, binding)
	}
	if ledger.Bindings == nil {
		ledger.Bindings = []Binding{}
	}
	return ledger, true, nil
}

// LedgerData renders the ledger's ConfigMap values deterministically.
func LedgerData(ledger Ledger) (map[string]string, error) {
	entries := CanonicalEntries(ledger.Entries)
	if entries == nil {
		entries = []Entry{}
	}
	entriesJSON, err := canonicalJSON(entries)
	if err != nil {
		return nil, err
	}
	states := ledger.States
	if states == nil {
		states = map[string]string{}
	}
	statesJSON, err := canonicalJSON(states)
	if err != nil {
		return nil, err
	}
	bindings := ledger.Bindings
	if bindings == nil {
		bindings = []Binding{}
	}
	bindingsJSON, err := canonicalJSON(bindings)
	if err != nil {
		return nil, err
	}
	return map[string]string{
		RevisionKey: ledger.LastAcceptedRevision,
		EntriesKey:  entriesJSON,
		StatesKey:   statesJSON,
		BindingsKey: bindingsJSON,
	}, nil
}

// SortDiagnostics orders diagnostics by the total-order key C-126 defines.
func SortDiagnostics(diagnostics []Diagnostic) {
	sort.Slice(diagnostics, func(left, right int) bool {
		return diagnosticLess(diagnostics[left], diagnostics[right])
	})
}

// DiagnosticsJSON serializes the sorted diagnostics, always as [] when empty.
func DiagnosticsJSON(diagnostics []Diagnostic) string {
	if diagnostics == nil {
		diagnostics = []Diagnostic{}
	}
	SortDiagnostics(diagnostics)
	encoded, err := canonicalJSON(diagnostics)
	if err != nil {
		return "[]"
	}
	return encoded
}

func diagnosticLess(left, right Diagnostic) bool {
	leftFields := []string{
		left.Revision, left.Code, left.Component, left.ComponentUID,
		left.RequestedPackageDigest, left.ObservedPackageDigest, left.Controller,
		left.Group, left.Resource, left.Namespace, left.Verb, left.ServiceAccount, left.ObservedAt,
	}
	rightFields := []string{
		right.Revision, right.Code, right.Component, right.ComponentUID,
		right.RequestedPackageDigest, right.ObservedPackageDigest, right.Controller,
		right.Group, right.Resource, right.Namespace, right.Verb, right.ServiceAccount, right.ObservedAt,
	}
	for index := range leftFields {
		if leftFields[index] != rightFields[index] {
			return leftFields[index] < rightFields[index]
		}
	}
	return false
}

func validState(state string) bool {
	return state == StatePending || state == StateActive || state == StateRetired
}

func entriesFromValue(list []any) ([]Entry, error) {
	entries := make([]Entry, 0, len(list))
	seen := map[string]bool{}
	for _, item := range list {
		object, ok := item.(map[string]any)
		if !ok {
			return nil, errors.New("every approval entry must be an object")
		}
		entry, err := entryFromObject(object)
		if err != nil {
			return nil, err
		}
		key := entry.CanonicalKey()
		if seen[key] {
			return nil, errors.New("duplicate approval entry")
		}
		seen[key] = true
		entries = append(entries, entry)
	}
	return entries, nil
}

func entryFromObject(object map[string]any) (Entry, error) {
	if len(object) != 6 {
		return Entry{}, errors.New("approval entry must carry exactly six fields")
	}
	fields := map[string]string{}
	for key, value := range object {
		text, ok := value.(string)
		if !ok {
			return Entry{}, fmt.Errorf("approval entry field %q must be a string", key)
		}
		fields[key] = text
	}
	for _, required := range []string{"component", "packageDigest", "controller", "group", "resource", "namespace"} {
		if _, ok := fields[required]; !ok {
			return Entry{}, fmt.Errorf("approval entry field %q is required", required)
		}
	}
	entry := Entry{
		Component: fields["component"], PackageDigest: fields["packageDigest"],
		Controller: fields["controller"], Group: fields["group"],
		Resource: fields["resource"], Namespace: fields["namespace"],
	}
	if err := ValidateEntryFields(entry); err != nil {
		return Entry{}, err
	}
	return entry, nil
}

func parseStoredEntries(data []byte) ([]Entry, error) {
	value, err := parseStrictJSON(data)
	if err != nil {
		return nil, fmt.Errorf("decode approval ledger entries: %w", err)
	}
	list, ok := value.([]any)
	if !ok {
		return nil, errors.New("approval ledger entries must be a JSON array")
	}
	entries, err := entriesFromValue(list)
	if err != nil {
		return nil, fmt.Errorf("invalid approval ledger entries: %w", err)
	}
	canonical, err := EntriesJSON(entries)
	if err != nil || string(data) != canonical {
		return nil, errors.New("approval ledger entries are not canonical")
	}
	return entries, nil
}

func parseEntryObjectKey(key string) (Entry, error) {
	value, err := parseStrictJSON([]byte(key))
	if err != nil {
		return Entry{}, fmt.Errorf("invalid approval state key: %w", err)
	}
	object, ok := value.(map[string]any)
	if !ok {
		return Entry{}, errors.New("approval state key must encode one entry object")
	}
	entry, err := entryFromObject(object)
	if err != nil {
		return Entry{}, err
	}
	if entry.CanonicalKey() != key {
		return Entry{}, errors.New("approval state key is not canonical")
	}
	return entry, nil
}

// parseStrictJSON parses one JSON value while detecting duplicate object keys
// and trailing input. Numbers decode as json.Number so type checks can reject
// them where only strings are legal.
func parseStrictJSON(data []byte) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	value, err := readStrictValue(decoder, 0)
	if err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		if err == nil {
			return nil, errors.New("JSON carries trailing content")
		}
		return nil, err
	}
	return value, nil
}

func readStrictValue(decoder *json.Decoder, depth int) (any, error) {
	if depth > 16 {
		return nil, errors.New("JSON nesting is too deep")
	}
	token, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	switch value := token.(type) {
	case json.Delim:
		switch value {
		case '{':
			object := map[string]any{}
			for decoder.More() {
				keyToken, err := decoder.Token()
				if err != nil {
					return nil, err
				}
				key, ok := keyToken.(string)
				if !ok {
					return nil, errors.New("JSON object key is not a string")
				}
				if _, duplicate := object[key]; duplicate {
					return nil, fmt.Errorf("duplicate JSON object key %q", key)
				}
				item, err := readStrictValue(decoder, depth+1)
				if err != nil {
					return nil, err
				}
				object[key] = item
			}
			if _, err := decoder.Token(); err != nil {
				return nil, err
			}
			return object, nil
		case '[':
			var list []any
			for decoder.More() {
				item, err := readStrictValue(decoder, depth+1)
				if err != nil {
					return nil, err
				}
				list = append(list, item)
			}
			if _, err := decoder.Token(); err != nil {
				return nil, err
			}
			if list == nil {
				list = []any{}
			}
			return list, nil
		default:
			return nil, fmt.Errorf("unexpected JSON delimiter %q", value)
		}
	default:
		return token, nil
	}
}

func canonicalJSON(value any) (string, error) {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return "", err
	}
	return strings.TrimSuffix(buffer.String(), "\n"), nil
}
