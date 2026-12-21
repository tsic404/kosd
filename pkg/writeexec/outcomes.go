package writeexec

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

// OutcomeRecord is the durable evidence one executor process keeps for a
// single submitted write, keyed by the dispatch evidence or write ID the
// control plane recorded before sending it (KOSD-C-138).
type OutcomeRecord struct {
	Key                        string    `json:"key"`
	Verb                       Verb      `json:"verb"`
	Outcome                    string    `json:"outcome"`
	State                      string    `json:"state,omitempty"`
	UID                        string    `json:"uid,omitempty"`
	ResultResourceVersion      string    `json:"resultResourceVersion,omitempty"`
	SessionHash                string    `json:"sessionHash,omitempty"`
	AccountID                  string    `json:"accountID,omitempty"`
	Username                   string    `json:"username,omitempty"`
	Role                       string    `json:"role,omitempty"`
	Extension                  string    `json:"extension,omitempty"`
	InstallationUID            string    `json:"installationUID,omitempty"`
	Declaration                string    `json:"declaration,omitempty"`
	Group                      string    `json:"group,omitempty"`
	Version                    string    `json:"version,omitempty"`
	Kind                       string    `json:"kind,omitempty"`
	Resource                   string    `json:"resource,omitempty"`
	Namespaced                 bool      `json:"namespaced,omitempty"`
	Namespace                  string    `json:"namespace,omitempty"`
	Name                       string    `json:"name,omitempty"`
	TargetUID                  string    `json:"targetUID,omitempty"`
	ResourceVersion            string    `json:"resourceVersion,omitempty"`
	DispatchEvidence           string    `json:"dispatchEvidence,omitempty"`
	WriteID                    string    `json:"writeID,omitempty"`
	Generation                 int64     `json:"generation,omitempty"`
	Reason                     string    `json:"reason,omitempty"`
	RefusalStatus              int       `json:"refusalStatus,omitempty"`
	RefusalCode                string    `json:"refusalCode,omitempty"`
	RefusalMessage             string    `json:"refusalMessage,omitempty"`
	Binding                    string    `json:"binding,omitempty"`
	OperationBinding           string    `json:"operationBinding,omitempty"`
	PlaceholderUID             string    `json:"placeholderUID,omitempty"`
	PlaceholderResourceVersion string    `json:"placeholderResourceVersion,omitempty"`
	RecordedAt                 time.Time `json:"recordedAt"`
}

// ErrOutcomeBindingConflict reports that an outcome key was already bound to a
// request with different content. The executor refuses to reuse the key rather
// than replay an answer for another write (KOSD-C-104, KOSD-C-128).
var ErrOutcomeBindingConflict = errors.New("writeexec: outcome key is bound to a different request")

// ErrOutcomeState reports a transition that does not fit the record's claim
// state. A sealed or completed claim is never reopened.
var ErrOutcomeState = errors.New("writeexec: outcome state does not allow this transition")

// ErrOutcomeUnregistered reports that a dispatch named a stage the shared
// ledger never registered. A missing record is not implicitly unclaimed: the
// control plane must register before a dispatch is permitted (KOSD-C-105).
var ErrOutcomeUnregistered = errors.New("writeexec: dispatch stage was never registered")

// ErrOutcomeGeneration reports that a claim or seal named a different
// registration generation than the ledger holds.
var ErrOutcomeGeneration = errors.New("writeexec: ledger generation does not match")

// ErrOutcomeSealedWithoutEvidence reports a sealed row that carries no
// persisted refusal evidence; it cannot confirm a failure and stays pending.
var ErrOutcomeSealedWithoutEvidence = errors.New("writeexec: sealed row has no persisted refusal evidence")

// One key's lifecycle is explicit: absent means unclaimed, claimed may mean an
// unknown storage result, sealed proves the storage call was never made, and
// final carries a confirmed answer.
const (
	OutcomeStateRegistered = "registered"
	OutcomeStateClaimed    = "claimed"
	OutcomeStateSealed     = "sealed"
	OutcomeStateFinal      = "final"
)

// OutcomeStore retains executor outcome records across process replacements.
type OutcomeStore interface {
	Record(ctx context.Context, record OutcomeRecord) error
	Lookup(ctx context.Context, key string) (OutcomeRecord, bool, error)
	// Register persists the first dispatch intent of one stage before it is
	// dispatched. It is the only way to create a record: an absent key is not
	// implicitly unclaimed, and a replacement executor never recreates a
	// lost record. Registering again only verifies the original record (KOSD-C-105,
	// KOSD-C-128).
	Register(ctx context.Context, record OutcomeRecord) (OutcomeRecord, bool, error)
	// Claim atomically moves a registered record to claimed. It returns the
	// existing record when the claim was lost, and an error when the key is
	// bound to a different request.
	Claim(ctx context.Context, record OutcomeRecord) (OutcomeRecord, bool, error)
	// Complete stores the final outcome for one claimed request.
	Complete(ctx context.Context, record OutcomeRecord) error
}

// OutcomeRefusal is the pre-storage refusal evidence persisted when a
// registered dispatch is sealed before any storage call.
type OutcomeRefusal struct {
	Status  int    `json:"status,omitempty"`
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
}

// SealResult reports whether the row is sealed after the call and returns the
// persisted record; only a call that completes registered -> sealed writes
// refusal evidence, and a later call reads that original evidence unchanged.
type SealResult struct {
	Sealed bool
	Record OutcomeRecord
}

// OutcomeSealer atomically cancels one claim before its storage call.
type OutcomeSealer interface {
	Seal(ctx context.Context, key, binding, operationBinding string, refusal OutcomeRefusal) (SealResult, error)
}

func sameOutcomeBinding(existing, incoming OutcomeRecord) bool {
	// The operation binding is the stable identity of one persisted stage:
	// it excludes the raw bearer token, so re-authentication cannot change it.
	// Compare it whenever either side carries one; fall back to the transport
	// seal only for records written before the operation binding existed.
	if existing.OperationBinding != "" || incoming.OperationBinding != "" {
		return existing.OperationBinding == incoming.OperationBinding
	}
	if existing.Binding != "" || incoming.Binding != "" {
		return existing.Binding == incoming.Binding
	}
	return true
}

func firstNonZero(values ...int64) int64 {
	for _, value := range values {
		if value != 0 {
			return value
		}
	}
	return 0
}

// ledgerGeneration derives the deterministic generation of one dispatch key so
// a re-registration after a lost response verifies the same original ledger
// row instead of creating a second one (KOSD-C-105, KOSD-C-128).
func ledgerGeneration(key string) int64 {
	sum := sha256.Sum256([]byte(key))
	var generation int64
	for _, byteValue := range sum[:8] {
		generation = generation<<8 | int64(byteValue)
	}
	if generation <= 0 {
		generation = 1
	}
	return generation
}

type memoryOutcomeStore struct {
	mu      sync.Mutex
	records map[string]OutcomeRecord
	order   []string
	limit   int
}

func newMemoryOutcomeStore(limit int) *memoryOutcomeStore {
	return &memoryOutcomeStore{records: map[string]OutcomeRecord{}, limit: limit}
}

func (m *memoryOutcomeStore) Record(_ context.Context, record OutcomeRecord) error {
	if record.Key == "" {
		return errors.New("writeexec: outcome record has no key")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, found := m.records[record.Key]; found && !sameOutcomeBinding(existing, record) {
		return ErrOutcomeBindingConflict
	}
	if _, exists := m.records[record.Key]; !exists {
		if m.limit > 0 && len(m.order) >= m.limit {
			delete(m.records, m.order[0])
			m.order = m.order[1:]
		}
		m.order = append(m.order, record.Key)
	}
	m.records[record.Key] = record
	return nil
}

func (m *memoryOutcomeStore) Lookup(_ context.Context, key string) (OutcomeRecord, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	record, found := m.records[key]
	return record, found, nil
}

func (m *memoryOutcomeStore) Register(_ context.Context, record OutcomeRecord) (OutcomeRecord, bool, error) {
	if record.Key == "" {
		return OutcomeRecord{}, false, errors.New("writeexec: outcome record has no key")
	}
	if record.Generation == 0 {
		record.Generation = ledgerGeneration(record.Key)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, found := m.records[record.Key]; found {
		if !sameOutcomeBinding(existing, record) {
			return OutcomeRecord{}, false, ErrOutcomeBindingConflict
		}
		if existing.Generation != 0 && existing.Generation != record.Generation {
			return OutcomeRecord{}, false, ErrOutcomeGeneration
		}
		return existing, false, nil
	}
	record.State = OutcomeStateRegistered
	record.Outcome = ""
	if m.limit > 0 && len(m.order) >= m.limit {
		delete(m.records, m.order[0])
		m.order = m.order[1:]
	}
	m.order = append(m.order, record.Key)
	m.records[record.Key] = record
	return record, true, nil
}

func (m *memoryOutcomeStore) Claim(_ context.Context, record OutcomeRecord) (OutcomeRecord, bool, error) {
	if record.Key == "" {
		return OutcomeRecord{}, false, errors.New("writeexec: outcome record has no key")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	existing, found := m.records[record.Key]
	if !found {
		return OutcomeRecord{}, false, ErrOutcomeUnregistered
	}
	if !sameOutcomeBinding(existing, record) {
		return OutcomeRecord{}, false, ErrOutcomeBindingConflict
	}
	if existing.Generation != 0 && existing.Generation != record.Generation {
		return OutcomeRecord{}, false, ErrOutcomeGeneration
	}
	if existing.State != OutcomeStateRegistered {
		return existing, false, nil
	}
	record.Outcome = OutcomePending
	record.State = OutcomeStateClaimed
	record.Generation = firstNonZero(existing.Generation, record.Generation)
	m.records[record.Key] = record
	return record, true, nil
}

func (m *memoryOutcomeStore) Complete(_ context.Context, record OutcomeRecord) error {
	if record.Key == "" {
		return errors.New("writeexec: outcome record has no key")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, found := m.records[record.Key]; found {
		if !sameOutcomeBinding(existing, record) {
			return ErrOutcomeBindingConflict
		}
		if existing.State == OutcomeStateSealed {
			return ErrOutcomeState
		}
		if existing.State != "" && existing.State != OutcomeStateClaimed {
			return ErrOutcomeState
		}
	} else {
		if m.limit > 0 && len(m.order) >= m.limit {
			delete(m.records, m.order[0])
			m.order = m.order[1:]
		}
		m.order = append(m.order, record.Key)
	}
	record.State = OutcomeStateFinal
	m.records[record.Key] = record
	return nil
}

func (m *memoryOutcomeStore) Seal(_ context.Context, key, binding, operationBinding string, refusal OutcomeRefusal) (SealResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	existing, found := m.records[key]
	if !found {
		return SealResult{}, ErrOutcomeUnregistered
	}
	want := OutcomeRecord{Binding: binding, OperationBinding: operationBinding}
	if !sameOutcomeBinding(existing, want) {
		return SealResult{}, ErrOutcomeBindingConflict
	}
	if existing.State == OutcomeStateSealed {
		return SealResult{Sealed: true, Record: existing}, nil
	}
	if existing.State != OutcomeStateRegistered {
		// Once storage may have been called, a replacement can never seal the
		// stage as never sent (KOSD-C-105).
		return SealResult{Record: existing}, nil
	}
	existing.State = OutcomeStateSealed
	existing.Outcome = "unavailable"
	existing.Reason = "sealed_before_call"
	existing.RefusalStatus = refusal.Status
	existing.RefusalCode = refusal.Code
	existing.RefusalMessage = refusal.Message
	m.records[key] = existing
	return SealResult{Sealed: true, Record: existing}, nil
}

// OutcomePending marks a claimed request whose storage answer has not been
// persisted yet.
const OutcomePending = "pending"

// FileOutcomeStore keeps the executor's outcome records in one JSON file so
// a replacement executor instance can still answer a recovery query
// (KOSD-C-138).
type FileOutcomeStore struct {
	path string
	mu   sync.Mutex
}

func NewFileOutcomeStore(path string) (*FileOutcomeStore, error) {
	if path == "" {
		return nil, errors.New("writeexec: outcome store path is required")
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("writeexec: resolve outcome store path: %w", err)
	}
	store := &FileOutcomeStore{path: absolute}
	if err := os.MkdirAll(filepath.Dir(absolute), 0o700); err != nil {
		return nil, fmt.Errorf("writeexec: create outcome store directory: %w", err)
	}
	lock, err := store.lockFile()
	if err != nil {
		return nil, err
	}
	defer unlockOutcomeFile(lock)
	if _, statErr := os.Stat(absolute); errors.Is(statErr, os.ErrNotExist) {
		if err := store.writeRecords(map[string]OutcomeRecord{}); err != nil {
			return nil, err
		}
	} else if statErr != nil {
		return nil, fmt.Errorf("writeexec: stat outcome store: %w", statErr)
	}
	if _, err := store.readRecords(); err != nil {
		return nil, err
	}
	return store, nil
}

func (f *FileOutcomeStore) readRecords() (map[string]OutcomeRecord, error) {
	raw, err := os.ReadFile(f.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("writeexec: outcome store disappeared: %w", err)
	}
	if err != nil {
		return nil, fmt.Errorf("writeexec: read outcome store: %w", err)
	}
	if len(raw) == 0 {
		return nil, errors.New("writeexec: outcome store is empty or corrupt")
	}
	records := map[string]OutcomeRecord{}
	if err := json.Unmarshal(raw, &records); err != nil {
		return nil, fmt.Errorf("writeexec: decode outcome store: %w", err)
	}
	return records, nil
}

func (f *FileOutcomeStore) lockFile() (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(f.path), 0o700); err != nil {
		return nil, fmt.Errorf("writeexec: create outcome store directory: %w", err)
	}
	lock, err := os.OpenFile(f.path+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("writeexec: open outcome store lock: %w", err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("writeexec: lock outcome store: %w", err)
	}
	return lock, nil
}

func unlockOutcomeFile(lock *os.File) {
	_ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	_ = lock.Close()
}

func (f *FileOutcomeStore) Record(_ context.Context, record OutcomeRecord) error {
	if record.Key == "" {
		return errors.New("writeexec: outcome record has no key")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	lock, err := f.lockFile()
	if err != nil {
		return err
	}
	defer unlockOutcomeFile(lock)
	records, err := f.readRecords()
	if err != nil {
		return err
	}
	if existing, found := records[record.Key]; found && !sameOutcomeBinding(existing, record) {
		return ErrOutcomeBindingConflict
	}
	records[record.Key] = record
	return f.writeRecords(records)
}

func (f *FileOutcomeStore) Lookup(_ context.Context, key string) (OutcomeRecord, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	lock, err := f.lockFile()
	if err != nil {
		return OutcomeRecord{}, false, err
	}
	defer unlockOutcomeFile(lock)
	records, err := f.readRecords()
	if err != nil {
		return OutcomeRecord{}, false, err
	}
	record, found := records[key]
	return record, found, nil
}

func (f *FileOutcomeStore) Register(_ context.Context, record OutcomeRecord) (OutcomeRecord, bool, error) {
	if record.Key == "" {
		return OutcomeRecord{}, false, errors.New("writeexec: outcome record has no key")
	}
	if record.Generation == 0 {
		record.Generation = ledgerGeneration(record.Key)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	lock, err := f.lockFile()
	if err != nil {
		return OutcomeRecord{}, false, err
	}
	defer unlockOutcomeFile(lock)
	records, err := f.readRecords()
	if err != nil {
		return OutcomeRecord{}, false, err
	}
	if existing, found := records[record.Key]; found {
		if !sameOutcomeBinding(existing, record) {
			return OutcomeRecord{}, false, ErrOutcomeBindingConflict
		}
		if existing.Generation != 0 && existing.Generation != record.Generation {
			return OutcomeRecord{}, false, ErrOutcomeGeneration
		}
		return existing, false, nil
	}
	record.State = OutcomeStateRegistered
	record.Outcome = ""
	records[record.Key] = record
	if err := f.writeRecords(records); err != nil {
		return OutcomeRecord{}, false, err
	}
	return record, true, nil
}

func (f *FileOutcomeStore) Claim(_ context.Context, record OutcomeRecord) (OutcomeRecord, bool, error) {
	if record.Key == "" {
		return OutcomeRecord{}, false, errors.New("writeexec: outcome record has no key")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	lock, err := f.lockFile()
	if err != nil {
		return OutcomeRecord{}, false, err
	}
	defer unlockOutcomeFile(lock)
	records, err := f.readRecords()
	if err != nil {
		return OutcomeRecord{}, false, err
	}
	existing, found := records[record.Key]
	if !found {
		return OutcomeRecord{}, false, ErrOutcomeUnregistered
	}
	if !sameOutcomeBinding(existing, record) {
		return OutcomeRecord{}, false, ErrOutcomeBindingConflict
	}
	if existing.Generation != 0 && existing.Generation != record.Generation {
		return OutcomeRecord{}, false, ErrOutcomeGeneration
	}
	if existing.State != OutcomeStateRegistered {
		return existing, false, nil
	}
	record.Outcome = OutcomePending
	record.State = OutcomeStateClaimed
	record.Generation = firstNonZero(existing.Generation, record.Generation)
	records[record.Key] = record
	if err := f.writeRecords(records); err != nil {
		return OutcomeRecord{}, false, err
	}
	return record, true, nil
}

func (f *FileOutcomeStore) Complete(_ context.Context, record OutcomeRecord) error {
	if record.Key == "" {
		return errors.New("writeexec: outcome record has no key")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	lock, err := f.lockFile()
	if err != nil {
		return err
	}
	defer unlockOutcomeFile(lock)
	records, err := f.readRecords()
	if err != nil {
		return err
	}
	if existing, found := records[record.Key]; found {
		if !sameOutcomeBinding(existing, record) {
			return ErrOutcomeBindingConflict
		}
		if existing.State == OutcomeStateSealed {
			return ErrOutcomeState
		}
		if existing.State != "" && existing.State != OutcomeStateClaimed {
			return ErrOutcomeState
		}
	}
	record.State = OutcomeStateFinal
	records[record.Key] = record
	return f.writeRecords(records)
}

func (f *FileOutcomeStore) Seal(_ context.Context, key, binding, operationBinding string, refusal OutcomeRefusal) (SealResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	lock, err := f.lockFile()
	if err != nil {
		return SealResult{}, err
	}
	defer unlockOutcomeFile(lock)
	records, err := f.readRecords()
	if err != nil {
		return SealResult{}, err
	}
	existing, found := records[key]
	if !found {
		return SealResult{}, ErrOutcomeUnregistered
	}
	want := OutcomeRecord{Binding: binding, OperationBinding: operationBinding}
	if !sameOutcomeBinding(existing, want) {
		return SealResult{}, ErrOutcomeBindingConflict
	}
	if existing.State == OutcomeStateSealed {
		return SealResult{Sealed: true, Record: existing}, nil
	}
	if existing.State != OutcomeStateRegistered {
		return SealResult{Record: existing}, nil
	}
	existing.State = OutcomeStateSealed
	existing.Outcome = "unavailable"
	existing.Reason = "sealed_before_call"
	existing.RefusalStatus = refusal.Status
	existing.RefusalCode = refusal.Code
	existing.RefusalMessage = refusal.Message
	records[key] = existing
	if err := f.writeRecords(records); err != nil {
		return SealResult{}, err
	}
	return SealResult{Sealed: true, Record: existing}, nil
}

func (f *FileOutcomeStore) writeRecords(records map[string]OutcomeRecord) error {
	raw, err := json.Marshal(records)
	if err != nil {
		return fmt.Errorf("writeexec: encode outcome store: %w", err)
	}
	temp, err := os.CreateTemp(filepath.Dir(f.path), ".write-outcomes-*")
	if err != nil {
		return fmt.Errorf("writeexec: create temporary outcome store: %w", err)
	}
	tempName := temp.Name()
	defer func() { _ = os.Remove(tempName) }()
	if _, err := temp.Write(raw); err != nil {
		_ = temp.Close()
		return fmt.Errorf("writeexec: write outcome store: %w", err)
	}
	if err := temp.Close(); err != nil {
		return fmt.Errorf("writeexec: close outcome store: %w", err)
	}
	if err := os.Rename(tempName, f.path); err != nil {
		return fmt.Errorf("writeexec: replace outcome store: %w", err)
	}
	return nil
}
