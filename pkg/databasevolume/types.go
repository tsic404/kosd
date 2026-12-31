// Package databasevolume reconciles the control-plane database volume
// operation object (KOSD-C-39, KOSD-C-146, KOSD-C-148).
//
// kosadm writes the authorized request to
// ConfigMap/kosd-database-volume-operation data["operation.json"]. This
// reconciler is its only consumer and the only writer of data["status.json"]
// and data["origin.json"]: it creates or adopts the fixed database Volume and
// its claim, observes the binding, and rolls the transaction back or purges it
// on request.
package databasevolume

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/tsic404/kosd/api"
)

// Operations the operation object accepts (KOSD-C-39).
const (
	OperationCreate            = "create"
	OperationAdopt             = "adopt"
	OperationBootstrapHostPath = "bootstrap-hostpath"
	OperationRollback          = "rollback"
	OperationPurge             = "purge"
)

// Phases of the operation status (KOSD-C-39).
const (
	PhasePending    = "Pending"
	PhaseAccepted   = "Accepted"
	PhaseBound      = "Bound"
	PhaseFailed     = "Failed"
	PhaseRolledBack = "RolledBack"
	PhasePurged     = "Purged"
)

// Source types of the operation request (KOSD-C-39, ADM-C-76).
const (
	SourceHostPath = "hostPath"
	SourcePVC      = "pvc"
)

// The closed failure reason set of the operation status (KOSD-C-39).
const (
	ReasonOperationInvalid        = "ResultStorageOperationInvalid"
	ReasonVolumeCreateFailed      = "ResultStorageVolumeCreateFailed"
	ReasonVolumeBindFailed        = "ResultStorageVolumeBindFailed"
	ReasonAdoptionMismatch        = "ResultStorageAdoptionMismatch"
	ReasonRollbackExistingClaim   = "ResultStorageRollbackExistingClaim"
	ReasonAdoptionRollbackFailed  = "ResultStorageAdoptionRollbackFailed"
	ReasonPurgeTokenInvalid       = "ResultStoragePurgeTokenInvalid"
	ReasonVolumeOwnershipMismatch = "ResultStorageVolumeOwnershipMismatch"
	ReasonVolumeDeleteUncertain   = "ResultStorageVolumeDeleteUncertain"
)

// controlPlaneStateDirectory is where the control-plane Deployment mounts the
// database; a legacy hostPath database is the hostPath volume mounted there.
const controlPlaneStateDirectory = "/var/lib/kosd/data"

// rollbackOf is the fixed rollback reference of a rollback request.
type rollbackOf struct {
	Operation string
	RequestID string
	VolumeUID string
}

// nodeConstraint is the single-key node pin of a node-local database volume.
type nodeConstraint struct {
	NodeName string
}

// declaration is the full PVC declaration the request carries.
type declaration struct {
	ClaimName        string
	StorageClassName string
	AccessModes      []string
	Storage          string
	VolumeMode       string
	NodeConstraint   *nodeConstraint
	raw              json.RawMessage
}

// request is one parsed operation.json.
type request struct {
	SchemaVersion    int
	RequestID        string
	Operation        string
	VolumeName       *string
	SourceType       string
	HostPath         *string
	ClaimName        *string
	Declaration      *declaration
	NodeConstraint   *nodeConstraint
	PurgeToken       *string
	PreexistingClaim bool
	RollbackOf       *rollbackOf

	raw               json.RawMessage
	declarationRaw    json.RawMessage
	nodeConstraintRaw json.RawMessage
}

// status is the fixed status.json shape (KOSD-C-39). Pointer fields encode the
// explicit JSON nulls the contract requires.
type status struct {
	SchemaVersion    int     `json:"schemaVersion"`
	RequestID        string  `json:"requestId"`
	Phase            string  `json:"phase"`
	Operation        string  `json:"operation"`
	VolumeUID        *string `json:"volumeUid"`
	ClaimName        *string `json:"claimName"`
	BoundNodeName    *string `json:"boundNodeName"`
	ReasonCode       *string `json:"reasonCode"`
	ObservedSpecHash *string `json:"observedSpecHash"`
}

// origin is the immutable operation evidence (KOSD-C-39): the full original
// request object, the Volume UID it created and the UID of the claim it
// created or adopted (null when none).
type origin struct {
	Operation json.RawMessage `json:"operation"`
	VolumeUID *string         `json:"volumeUid"`
	PVCUID    *string         `json:"pvcUid"`
}

// terminalPhase reports a phase that will not change again, so a replay of
// the same request does not re-execute anything (KOSD-C-39).
func terminalPhase(phase string) bool {
	switch phase {
	case PhaseAccepted, PhaseBound, PhaseFailed, PhaseRolledBack, PhasePurged:
		return true
	}
	return false
}

// parseStatus decodes a recorded status.json; a missing or unreadable value is
// nil.
func parseStatus(raw string) *status {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	decoded := &status{}
	if err := json.Unmarshal([]byte(raw), decoded); err != nil {
		return nil
	}
	return decoded
}

// parseOrigin decodes a recorded origin.json; a missing or unreadable value is
// nil.
func parseOrigin(raw string) *origin {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	decoded := &origin{}
	if err := json.Unmarshal([]byte(raw), decoded); err != nil {
		return nil
	}
	if len(decoded.Operation) == 0 {
		return nil
	}
	return decoded
}

// lenientIdentity reads the request id and operation of a malformed request so
// its Failed status can still echo them.
func lenientIdentity(raw []byte) (string, string) {
	var fields struct {
		RequestID string `json:"requestId"`
		Operation string `json:"operation"`
	}
	_ = json.Unmarshal(raw, &fields)
	return fields.RequestID, fields.Operation
}

// parseRequest validates operation.json's fixed fields (KOSD-C-39). Every
// format violation is ResultStorageOperationInvalid.
func parseRequest(raw []byte) (*request, error) {
	fields, err := decodeObject(raw)
	if err != nil {
		return nil, err
	}
	allowed := map[string]bool{
		"schemaVersion": true, "requestId": true, "operation": true,
		"volumeName": true, "sourceType": true, "hostPath": true,
		"claimName": true, "declaration": true, "nodeConstraint": true,
		"purgeToken": true, "preexistingClaim": true, "rollbackOf": true,
	}
	for key := range fields {
		if !allowed[key] {
			return nil, fmt.Errorf("unknown request field %q", key)
		}
	}
	parsed := &request{raw: append(json.RawMessage(nil), raw...)}
	if err := decodeField(fields, "schemaVersion", &parsed.SchemaVersion); err != nil {
		return nil, err
	}
	if parsed.SchemaVersion != 1 {
		return nil, fmt.Errorf("schemaVersion must be 1")
	}
	if err := decodeField(fields, "requestId", &parsed.RequestID); err != nil {
		return nil, err
	}
	if strings.TrimSpace(parsed.RequestID) == "" {
		return nil, fmt.Errorf("requestId is required")
	}
	if err := decodeField(fields, "operation", &parsed.Operation); err != nil {
		return nil, err
	}
	switch parsed.Operation {
	case OperationCreate, OperationAdopt, OperationBootstrapHostPath, OperationRollback, OperationPurge:
	default:
		return nil, fmt.Errorf("operation %q is not one of create, adopt, bootstrap-hostpath, rollback or purge", parsed.Operation)
	}
	if err := decodeOptionalString(fields, "volumeName", &parsed.VolumeName); err != nil {
		return nil, err
	}
	if err := decodeField(fields, "sourceType", &parsed.SourceType); err != nil {
		return nil, err
	}
	if parsed.SourceType != SourceHostPath && parsed.SourceType != SourcePVC {
		return nil, fmt.Errorf("sourceType %q is not hostPath or pvc", parsed.SourceType)
	}
	if err := decodeOptionalString(fields, "hostPath", &parsed.HostPath); err != nil {
		return nil, err
	}
	if err := decodeOptionalString(fields, "claimName", &parsed.ClaimName); err != nil {
		return nil, err
	}
	if err := decodeOptionalString(fields, "purgeToken", &parsed.PurgeToken); err != nil {
		return nil, err
	}
	if err := decodeField(fields, "preexistingClaim", &parsed.PreexistingClaim); err != nil {
		return nil, err
	}

	rawDeclaration := fields["declaration"]
	parsed.declarationRaw = rawDeclaration
	if rawDeclaration != nil {
		decoded, err := parseDeclaration(rawDeclaration)
		if err != nil {
			return nil, err
		}
		parsed.Declaration = decoded
	}
	rawConstraint := fields["nodeConstraint"]
	parsed.nodeConstraintRaw = rawConstraint
	if rawConstraint != nil {
		constraint, err := parseNodeConstraint(rawConstraint)
		if err != nil {
			return nil, err
		}
		parsed.NodeConstraint = constraint
	}
	if rawRollback := fields["rollbackOf"]; rawRollback != nil && !isNull(rawRollback) {
		rollback, err := parseRollbackOf(rawRollback)
		if err != nil {
			return nil, err
		}
		parsed.RollbackOf = rollback
	}
	if err := validateOperationShape(parsed); err != nil {
		return nil, err
	}
	return parsed, nil
}

// validateOperationShape enforces the per-operation field rules of KOSD-C-39.
func validateOperationShape(req *request) error {
	switch req.Operation {
	case OperationCreate, OperationAdopt:
		if req.RollbackOf != nil {
			return fmt.Errorf("%s must not carry rollbackOf", req.Operation)
		}
		if err := validatePVCRequest(req); err != nil {
			return err
		}
		if req.Operation == OperationCreate && req.PreexistingClaim {
			return fmt.Errorf("create requires preexistingClaim=false")
		}
		if req.Operation == OperationAdopt && !req.PreexistingClaim {
			return fmt.Errorf("adopt requires preexistingClaim=true")
		}
	case OperationBootstrapHostPath:
		if req.SourceType != SourceHostPath {
			return fmt.Errorf("bootstrap-hostpath requires sourceType=hostPath")
		}
		if req.HostPath == nil || !strings.HasPrefix(*req.HostPath, "/") {
			return fmt.Errorf("bootstrap-hostpath requires an absolute hostPath")
		}
		if req.VolumeName != nil || req.ClaimName != nil || req.Declaration != nil || req.NodeConstraint != nil || req.PurgeToken != nil || req.RollbackOf != nil {
			return fmt.Errorf("bootstrap-hostpath carries no volume, claim, declaration, nodeConstraint, purgeToken or rollbackOf")
		}
		if req.PreexistingClaim {
			return fmt.Errorf("bootstrap-hostpath requires preexistingClaim=false")
		}
	case OperationRollback:
		if req.RollbackOf == nil {
			return fmt.Errorf("rollback requires rollbackOf")
		}
		if err := validatePVCRequest(req); err != nil {
			return err
		}
		if req.RollbackOf.Operation == OperationAdopt && !req.PreexistingClaim {
			return fmt.Errorf("an adopt rollback copies preexistingClaim=true")
		}
	case OperationPurge:
		if req.SourceType != SourcePVC {
			return fmt.Errorf("purge requires sourceType=pvc")
		}
		if req.HostPath != nil || req.RollbackOf != nil {
			return fmt.Errorf("purge carries no hostPath or rollbackOf")
		}
		if req.VolumeName == nil || *req.VolumeName != api.DatabaseVolumeName {
			return fmt.Errorf("purge requires volumeName=%s", api.DatabaseVolumeName)
		}
		if req.ClaimName != nil && *req.ClaimName != api.DatabaseVolumeName {
			return fmt.Errorf("purge requires claimName=%s or null", api.DatabaseVolumeName)
		}
	}
	return nil
}

// validatePVCRequest checks the fixed PVC-operation fields.
func validatePVCRequest(req *request) error {
	if req.SourceType != SourcePVC {
		return fmt.Errorf("%s requires sourceType=pvc", req.Operation)
	}
	if req.VolumeName == nil || *req.VolumeName != api.DatabaseVolumeName {
		return fmt.Errorf("%s requires volumeName=%s", req.Operation, api.DatabaseVolumeName)
	}
	if req.ClaimName == nil || *req.ClaimName != api.DatabaseVolumeName {
		return fmt.Errorf("%s requires claimName=%s", req.Operation, api.DatabaseVolumeName)
	}
	if req.HostPath != nil {
		return fmt.Errorf("%s carries no hostPath", req.Operation)
	}
	if req.PurgeToken != nil {
		return fmt.Errorf("%s carries no purgeToken", req.Operation)
	}
	if req.Declaration == nil {
		return fmt.Errorf("%s requires a PVC declaration", req.Operation)
	}
	if req.Declaration.ClaimName != api.DatabaseVolumeName {
		return fmt.Errorf("declaration claimName must be %s", api.DatabaseVolumeName)
	}
	if req.NodeConstraint == nil {
		return fmt.Errorf("%s requires nodeConstraint", req.Operation)
	}
	if req.Declaration.NodeConstraint != nil && req.Declaration.NodeConstraint.NodeName != req.NodeConstraint.NodeName {
		return fmt.Errorf("declaration nodeConstraint differs from nodeConstraint")
	}
	return nil
}

// parseDeclaration decodes the full PVC declaration.
func parseDeclaration(raw json.RawMessage) (*declaration, error) {
	if isNull(raw) {
		return nil, nil
	}
	fields, err := decodeObject(raw)
	if err != nil {
		return nil, fmt.Errorf("declaration: %w", err)
	}
	allowed := map[string]bool{
		"claimName": true, "storageClassName": true, "accessModes": true,
		"resources": true, "volumeMode": true, "nodeConstraint": true,
		"sourceType": true, "path": true,
	}
	for key := range fields {
		if !allowed[key] {
			return nil, fmt.Errorf("declaration has unknown field %q", key)
		}
	}
	parsed := &declaration{raw: append(json.RawMessage(nil), raw...)}
	if err := decodeField(fields, "claimName", &parsed.ClaimName); err != nil {
		return nil, fmt.Errorf("declaration claimName: %w", err)
	}
	if err := decodeField(fields, "storageClassName", &parsed.StorageClassName); err != nil {
		return nil, fmt.Errorf("declaration storageClassName: %w", err)
	}
	if parsed.StorageClassName == "" {
		return nil, fmt.Errorf("declaration storageClassName is required")
	}
	if err := decodeField(fields, "accessModes", &parsed.AccessModes); err != nil {
		return nil, fmt.Errorf("declaration accessModes: %w", err)
	}
	if len(parsed.AccessModes) == 0 {
		return nil, fmt.Errorf("declaration accessModes is required")
	}
	for _, mode := range parsed.AccessModes {
		if strings.TrimSpace(mode) == "" {
			return nil, fmt.Errorf("declaration accessModes carries an empty mode")
		}
	}
	if err := decodeField(fields, "volumeMode", &parsed.VolumeMode); err != nil {
		return nil, fmt.Errorf("declaration volumeMode: %w", err)
	}
	if parsed.VolumeMode != "Filesystem" {
		return nil, fmt.Errorf("declaration volumeMode must be Filesystem")
	}
	if rawResources := fields["resources"]; rawResources == nil {
		return nil, fmt.Errorf("declaration resources.requests.storage is required")
	} else {
		storage, err := parseStorageRequest(rawResources)
		if err != nil {
			return nil, err
		}
		parsed.Storage = storage
	}
	if rawConstraint := fields["nodeConstraint"]; rawConstraint != nil && !isNull(rawConstraint) {
		constraint, err := parseNodeConstraint(rawConstraint)
		if err != nil {
			return nil, fmt.Errorf("declaration nodeConstraint: %w", err)
		}
		parsed.NodeConstraint = constraint
	}
	if sourceType, present := fields["sourceType"]; present && !isNull(sourceType) {
		var value string
		if err := json.Unmarshal(sourceType, &value); err != nil || value != SourcePVC {
			return nil, fmt.Errorf("declaration sourceType must be pvc")
		}
	}
	if path, present := fields["path"]; present && !isNull(path) {
		return nil, fmt.Errorf("a pvc declaration carries no path")
	}
	return parsed, nil
}

// parseStorageRequest reads resources.requests.storage.
func parseStorageRequest(raw json.RawMessage) (string, error) {
	fields, err := decodeObject(raw)
	if err != nil {
		return "", fmt.Errorf("declaration resources: %w", err)
	}
	for key := range fields {
		if key != "requests" {
			return "", fmt.Errorf("declaration resources has unknown field %q", key)
		}
	}
	rawRequests := fields["requests"]
	if rawRequests == nil {
		return "", fmt.Errorf("declaration resources.requests.storage is required")
	}
	requests, err := decodeObject(rawRequests)
	if err != nil {
		return "", fmt.Errorf("declaration resources.requests: %w", err)
	}
	for key := range requests {
		if key != "storage" {
			return "", fmt.Errorf("declaration resources.requests has unknown field %q", key)
		}
	}
	rawStorage := requests["storage"]
	if rawStorage == nil {
		return "", fmt.Errorf("declaration resources.requests.storage is required")
	}
	var storage string
	if err := json.Unmarshal(rawStorage, &storage); err != nil || storage == "" {
		return "", fmt.Errorf("declaration resources.requests.storage must be a non-empty string")
	}
	quantity, err := resource.ParseQuantity(storage)
	if err != nil || quantity.Sign() <= 0 {
		return "", fmt.Errorf("declaration resources.requests.storage %q is not a positive quantity", storage)
	}
	return storage, nil
}

// parseNodeConstraint requires exactly {"nodeName":"<non-empty>"} (ADM-C-70).
func parseNodeConstraint(raw json.RawMessage) (*nodeConstraint, error) {
	if isNull(raw) {
		return nil, nil
	}
	fields, err := decodeObject(raw)
	if err != nil {
		return nil, err
	}
	if len(fields) != 1 {
		return nil, fmt.Errorf("nodeConstraint must carry only nodeName")
	}
	rawNode, ok := fields["nodeName"]
	if !ok {
		return nil, fmt.Errorf("nodeConstraint must carry only nodeName")
	}
	var node string
	if err := json.Unmarshal(rawNode, &node); err != nil || strings.TrimSpace(node) == "" {
		return nil, fmt.Errorf("nodeConstraint nodeName must be a non-empty string")
	}
	return &nodeConstraint{NodeName: node}, nil
}

// parseRollbackOf requires the three fixed non-empty string keys and nothing
// else (KOSD-C-39).
func parseRollbackOf(raw json.RawMessage) (*rollbackOf, error) {
	fields, err := decodeObject(raw)
	if err != nil {
		return nil, fmt.Errorf("rollbackOf: %w", err)
	}
	allowed := map[string]bool{"operation": true, "requestId": true, "volumeUid": true}
	for key := range fields {
		if !allowed[key] {
			return nil, fmt.Errorf("rollbackOf has unknown field %q", key)
		}
	}
	parsed := &rollbackOf{}
	for key, target := range map[string]*string{"operation": &parsed.Operation, "requestId": &parsed.RequestID, "volumeUid": &parsed.VolumeUID} {
		rawValue, present := fields[key]
		if !present {
			return nil, fmt.Errorf("rollbackOf requires %s", key)
		}
		if err := json.Unmarshal(rawValue, target); err != nil || strings.TrimSpace(*target) == "" {
			return nil, fmt.Errorf("rollbackOf %s must be a non-empty string", key)
		}
	}
	if parsed.Operation != OperationCreate && parsed.Operation != OperationAdopt {
		return nil, fmt.Errorf("rollbackOf operation %q is not create or adopt", parsed.Operation)
	}
	return parsed, nil
}

// decodeObject decodes a JSON object; null and non-objects are errors.
func decodeObject(raw []byte) (map[string]json.RawMessage, error) {
	if isNull(raw) {
		return nil, fmt.Errorf("expected a JSON object, got null")
	}
	fields := map[string]json.RawMessage{}
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(&fields); err != nil {
		return nil, fmt.Errorf("expected a JSON object: %w", err)
	}
	if fields == nil {
		return nil, fmt.Errorf("expected a JSON object")
	}
	return fields, nil
}

// decodeField decodes one required typed field.
func decodeField(fields map[string]json.RawMessage, key string, target any) error {
	raw, present := fields[key]
	if !present || isNull(raw) {
		return fmt.Errorf("%s is required", key)
	}
	if err := json.Unmarshal(raw, target); err != nil {
		return fmt.Errorf("%s: %w", key, err)
	}
	return nil
}

// decodeOptionalString decodes a string-or-null field; absent means null.
func decodeOptionalString(fields map[string]json.RawMessage, key string, target **string) error {
	raw, present := fields[key]
	if !present || isNull(raw) {
		*target = nil
		return nil
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return fmt.Errorf("%s must be a string or null: %w", key, err)
	}
	*target = &value
	return nil
}

// isNull reports whether raw is the JSON null literal.
func isNull(raw []byte) bool {
	return strings.TrimSpace(string(raw)) == "null"
}

// canonicalJSON re-encodes raw with sorted object keys and no whitespace.
func canonicalJSON(raw []byte) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		return nil, err
	}
	return json.Marshal(value)
}

// observedSpecHash computes the SHA-256 lower hex of the canonical UTF-8 JSON
// object {claimName,declaration,nodeConstraint,volumeName} (KOSD-C-38).
func observedSpecHash(req *request) (string, error) {
	declaration, err := canonicalJSON(req.declarationRaw)
	if err != nil {
		return "", fmt.Errorf("canonical declaration: %w", err)
	}
	constraint, err := canonicalJSON(req.nodeConstraintRaw)
	if err != nil {
		return "", fmt.Errorf("canonical nodeConstraint: %w", err)
	}
	// The struct field order is the required lexicographic key order.
	input := struct {
		ClaimName      string          `json:"claimName"`
		Declaration    json.RawMessage `json:"declaration"`
		NodeConstraint json.RawMessage `json:"nodeConstraint"`
		VolumeName     string          `json:"volumeName"`
	}{
		ClaimName:      api.DatabaseVolumeName,
		Declaration:    declaration,
		NodeConstraint: constraint,
		VolumeName:     api.DatabaseVolumeName,
	}
	encoded, err := json.Marshal(input)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

// sameDeclaration reports whether two requests carry the same declaration
// field-by-field.
func sameDeclaration(left, right *request) bool {
	if left.Declaration == nil || right.Declaration == nil {
		return left.Declaration == nil && right.Declaration == nil
	}
	leftJSON, leftErr := canonicalJSON(left.declarationRaw)
	rightJSON, rightErr := canonicalJSON(right.declarationRaw)
	if leftErr != nil || rightErr != nil {
		return false
	}
	return bytes.Equal(leftJSON, rightJSON)
}

// sortedModes returns access modes in sorted order for comparison.
func sortedModes(modes []string) []string {
	sorted := append([]string(nil), modes...)
	sort.Strings(sorted)
	return sorted
}

// stringPtr returns a pointer to value.
func stringPtr(value string) *string {
	return &value
}
