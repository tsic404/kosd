package identity

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/write"
)

// TestOpenReadOnly__reads_the_written_session_and_allows_no_write covers
// KOSD-C-104's handle: the extension executor reads the same session record the
// control plane wrote and cannot mint one (KOSD-TC-118 / KOSD-AC-58).
func TestOpenReadOnly__reads_the_written_session_and_allows_no_write(t *testing.T) {
	ctx := context.Background()
	service, clock, store := newTestServiceWithStore(t, &fakeOwned{})
	bootstrap, err := service.BootstrapOwner(ctx, "owner")
	if err != nil {
		t.Fatalf("bootstrap owner: %v", err)
	}
	login, err := service.Login(ctx, "owner", bootstrap.OneTimePassword)
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	hash := login.Session.TokenHash()
	if hash == "" {
		t.Fatal("the issued session carries no token digest")
	}

	readOnly, err := OpenReadOnly(ctx, store.Path())
	if err != nil {
		t.Fatalf("open the database read-only: %v", err)
	}
	t.Cleanup(func() { _ = readOnly.Close() })
	record, err := readOnly.Session(ctx, hash)
	if err != nil {
		t.Fatalf("read the session through the read-only handle: %v", err)
	}
	if record.Username != "owner" || record.Role != write.RoleOwner {
		t.Fatalf("read-only session = %+v, want the Owner's session", record)
	}
	if err := readOnly.Ping(ctx); err != nil {
		t.Fatalf("ping the read-only handle: %v", err)
	}
	if err := readOnly.CreateUser(ctx, User{
		ID: "later", Username: "later", Role: write.RoleMember,
		PasswordHash: "digest", CreatedAt: clock.Now(), UpdatedAt: clock.Now(),
	}); err == nil {
		t.Fatal("the read-only handle wrote an account")
	}
	if _, err := OpenReadOnly(ctx, ""); err == nil {
		t.Fatal("a read-only handle without a path was accepted")
	}
}

// TestSettingValues__store_and_read_one_scope_target covers C-23's storage: a
// value is upserted per scope and target, and another target stays empty
// (KOSD-TC-63 / KOSD-AC-3).
func TestSettingValues__store_and_read_one_scope_target(t *testing.T) {
	ctx := context.Background()
	service, clock, store := newTestServiceWithStore(t, &fakeOwned{})
	if service == nil {
		t.Fatal("no service")
	}
	if err := store.SetSettingValue(ctx, "cluster", "", "logs.retention", "7d"); err != nil {
		t.Fatalf("write a setting: %v", err)
	}
	clock.Advance(time.Hour)
	if err := store.SetSettingValue(ctx, "cluster", "", "logs.retention", "14d"); err != nil {
		t.Fatalf("overwrite a setting: %v", err)
	}
	if err := store.SetSettingValue(ctx, "cluster", "", "logs.level", "info"); err != nil {
		t.Fatalf("write a second setting: %v", err)
	}
	values, err := store.SettingValues(ctx, "cluster", "")
	if err != nil {
		t.Fatalf("read settings: %v", err)
	}
	if len(values) != 2 || values["logs.retention"] != "14d" || values["logs.level"] != "info" {
		t.Fatalf("settings = %v, want the upserted pair", values)
	}
	other, err := store.SettingValues(ctx, "cluster", "node-a")
	if err != nil {
		t.Fatalf("read another target: %v", err)
	}
	if len(other) != 0 {
		t.Fatalf("another target holds %v, want nothing", other)
	}
}

// TestTerminalEvents__append_and_page_one_session covers KOSD-C-92 / KOSD-C-96
// (KOSD-TC-183 / KOSD-AC-83):
// the trail accepts inserts, pages one session by cursor, and round-trips the
// input sequence.
func TestTerminalEvents__append_and_page_one_session(t *testing.T) {
	ctx := context.Background()
	service, clock, store := newTestServiceWithStore(t, &fakeOwned{})
	if service == nil {
		t.Fatal("no service")
	}
	sequence := uint64(7)
	events := []controlplane.TerminalEvent{
		{Actor: "owner", SessionID: "s1", Event: "open", Result: "accepted", OccurredAt: clock.Now()},
		{Actor: "owner", SessionID: "s1", Event: "input", Result: "accepted", Sequence: &sequence, OccurredAt: clock.Now()},
		{Actor: "owner", SessionID: "s1", Event: "close", Result: "accepted", Reason: "terminal_connection_lost", OccurredAt: clock.Now()},
		{Actor: "other", SessionID: "s2", Event: "open", Result: "rejected", OccurredAt: clock.Now()},
	}
	for _, event := range events {
		if err := store.AppendTerminalEvent(ctx, event); err != nil {
			t.Fatalf("append %s: %v", event.Event, err)
		}
	}
	if err := store.Ping(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}

	first, cursor, err := store.TerminalEvents(ctx, "s1", 0, 2)
	if err != nil {
		t.Fatalf("read the first page: %v", err)
	}
	if len(first) != 2 || first[0].Event != "open" || first[1].Event != "input" {
		t.Fatalf("first page = %+v, want the two oldest records", first)
	}
	if first[1].Sequence == nil || *first[1].Sequence != sequence {
		t.Fatalf("input sequence = %v, want %d", first[1].Sequence, sequence)
	}
	if cursor != first[1].ID {
		t.Fatalf("cursor = %d, want the last event of the page %d", cursor, first[1].ID)
	}
	second, cursor, err := store.TerminalEvents(ctx, "s1", cursor, 2)
	if err != nil {
		t.Fatalf("read the second page: %v", err)
	}
	if len(second) != 1 || second[0].Event != "close" {
		t.Fatalf("second page = %+v, want the last record", second)
	}
	if second[0].Reason != "terminal_connection_lost" {
		t.Fatalf("end reason = %q, want the recorded termination reason", second[0].Reason)
	}
	if cursor != 0 {
		t.Fatalf("cursor after the last page = %d, want 0", cursor)
	}
	all, cursor, err := store.TerminalEvents(ctx, "s1", 0, 0)
	if err != nil {
		t.Fatalf("read with the default page size: %v", err)
	}
	if len(all) != 3 || cursor != 0 {
		t.Fatalf("default page = %d record(s), cursor %d, want all three", len(all), cursor)
	}
}

// TestTerminalAuditTrail__uses_the_account_database covers KOSD-C-92's wiring
// (KOSD-TC-183 / KOSD-AC-83):
// the terminal trail is the account database, so it is exported with it.
func TestTerminalAuditTrail__uses_the_account_database(t *testing.T) {
	ctx := context.Background()
	_, clock, store := newTestServiceWithStore(t, &fakeOwned{})
	trail := TerminalAuditTrail{Store: store}
	if err := trail.Available(ctx); err != nil {
		t.Fatalf("available = %v, want the database to answer", err)
	}
	if err := trail.Append(ctx, controlplane.TerminalEvent{
		Actor: "owner", SessionID: "t1", Event: "open", Result: "accepted", OccurredAt: clock.Now(),
	}); err != nil {
		t.Fatalf("append: %v", err)
	}
	events, cursor, err := trail.Read(ctx, "t1", 0, 10)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(events) != 1 || events[0].Actor != "owner" || events[0].Event != "open" || cursor != 0 {
		t.Fatalf("trail = %+v, cursor %d, want the appended record", events, cursor)
	}
}

// TestTerminalConsole__resolves_the_console_session_and_ends_with_it covers
// KOSD-C-91 (KOSD-TC-183 / KOSD-AC-83): the terminal console reads the request's session, a token-only path
// resolves it by digest, and the same account and role feed the authorizer.
func TestTerminalConsole__resolves_the_console_session_and_ends_with_it(t *testing.T) {
	ctx := context.Background()
	service, clock, store := newTestServiceWithStore(t, &fakeOwned{})
	console := TerminalSessions{Service: service, Store: store}

	if _, ok := console.Session(ctx); ok {
		t.Fatal("a request without a session resolved one")
	}
	if _, ok := (TerminalSessions{}).Session(ctx); ok {
		t.Fatal("a console without a service resolved a session")
	}
	if _, ok, err := (TerminalSessions{}).Alive(ctx, "digest"); ok || err == nil {
		t.Fatal("a console without a store resolved a session")
	}
	if _, ok, err := console.Alive(ctx, ""); ok || err != nil {
		t.Fatal("an empty digest resolved a session")
	}

	bootstrap, err := service.BootstrapOwner(ctx, "owner")
	if err != nil {
		t.Fatalf("bootstrap owner: %v", err)
	}
	login, err := service.Login(ctx, "owner", bootstrap.OneTimePassword)
	if err != nil {
		t.Fatalf("first login: %v", err)
	}
	resolved, ok := console.Session(withSession(ctx, login.Session))
	if !ok || resolved.Username != "owner" || resolved.ConsoleHash != login.Session.TokenHash() ||
		!resolved.ExpiresAt.Equal(login.Session.ExpiresAt) {
		t.Fatalf("resolved console session = %+v (ok %v), want the request's session", resolved, ok)
	}
	// The one-time password still in use keeps a terminal token from becoming
	// alive; the console session itself is resolvable.
	if _, ok, err := console.Alive(ctx, login.Session.TokenHash()); ok || err != nil {
		t.Fatal("a session that must change its password was reported alive")
	}
	if err := service.ChangePassword(ctx, login.Token, bootstrap.OneTimePassword, "owner-password"); err != nil {
		t.Fatalf("replace the one-time password: %v", err)
	}
	fresh, err := service.Login(ctx, "owner", "owner-password")
	if err != nil {
		t.Fatalf("login with the new password: %v", err)
	}
	alive, ok, err := console.Alive(ctx, fresh.Session.TokenHash())
	if !ok || err != nil {
		t.Fatal("a usable session was not alive")
	}
	if alive.Username != "owner" || alive.Role != string(write.RoleOwner) ||
		alive.ConsoleHash != fresh.Session.TokenHash() {
		t.Fatalf("alive session = %+v, want the account's current identity", alive)
	}

	// The role the console carries is what the authorizer judges.
	ownerContext := console.WithSession(context.Background(), alive)
	session, ok := FromContext(ownerContext)
	if !ok || session.Username != "owner" || session.Role != write.RoleOwner {
		t.Fatalf("session on the terminal context = %+v (ok %v)", session, ok)
	}
	if _, err := (Authorizer{}).Decide(ownerContext, controlplane.Request{Verb: controlplane.VerbRead}); err != nil {
		t.Fatalf("the Owner's read = %v", err)
	}
	guestContext := console.WithSession(context.Background(), controlplane.TerminalSession{
		Username: "guest", Role: string(write.RoleGuest),
	})
	if _, err := (Authorizer{}).Decide(guestContext, controlplane.Request{Verb: controlplane.VerbCreate}); !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("a Guest write on the terminal context = %v, want permission denied", err)
	}

	// The idle bound ends the console session, so a terminal token bound to it
	// stops being alive.
	clock.Advance(SessionIdleTimeout + time.Minute)
	if _, ok, err := console.Alive(ctx, fresh.Session.TokenHash()); ok || err != nil {
		t.Fatal("an idle-exceeded session was reported alive")
	}

	// A store that cannot answer is unknown, not a confirmed end (KOSD-C-12):
	// the recheck reports an error and the caller must not settle a binding.
	if _, ok, err := console.Alive(ctx, "never-issued-digest"); ok || err != nil {
		t.Fatalf("an absent session = alive %v, err %v; want a confirmed end", ok, err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}
	if _, ok, err := console.Alive(ctx, fresh.Session.TokenHash()); ok || err == nil {
		t.Fatalf("a store that cannot answer = alive %v, err %v; want an unknown state", ok, err)
	}
	if _, ok, err := console.Alive(ctx, "absent-digest"); ok || err == nil {
		t.Fatalf("a missing session on a closed store = alive %v, err %v; want an unknown state", ok, err)
	}
}

// TestSessionCache__bounds_the_in_memory_copy keeps the degraded-mode copy from
// growing past its bound (KOSD-TC-117 / KOSD-AC-58, C-61).
func TestSessionCache__bounds_the_in_memory_copy(t *testing.T) {
	cache := newSessionCache()
	live := Session{IdleExpiresAt: time.Now().Add(time.Hour), AbsoluteExpiresAt: time.Now().Add(time.Hour)}
	for index := range sessionCacheLimit {
		cache.put("session-"+strconv.Itoa(index), live)
	}
	if len(cache.entries) != sessionCacheLimit {
		t.Fatalf("cache holds %d entries, want the limit %d", len(cache.entries), sessionCacheLimit)
	}
	cache.put("one-more", live)
	if len(cache.entries) != 1 {
		t.Fatalf("cache holds %d entries after the overflow, want the newest only", len(cache.entries))
	}
}

// TestSessionCache__forgets_expired_copies keeps a stale copy from standing in
// for a session the database no longer serves (KOSD-TC-117 / KOSD-AC-58,
// C-61, C-63).
func TestSessionCache__forgets_expired_copies(t *testing.T) {
	cache := newSessionCache()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	expired := Session{IdleExpiresAt: now.Add(-time.Minute), AbsoluteExpiresAt: now.Add(time.Hour)}
	cache.put("expired", expired)
	if _, ok := cache.get("expired", now); ok {
		t.Fatal("an expired copy was returned")
	}
	if _, ok := cache.get("missing", now); ok {
		t.Fatal("a missing copy was returned")
	}
	if _, ok := cache.get("expired", now); ok {
		t.Fatal("an expired copy survived the read")
	}

	cache.put("live", Session{IdleExpiresAt: now.Add(time.Hour), AbsoluteExpiresAt: now.Add(2 * time.Hour)})
	if fresh, ok := cache.get("live", now); !ok || fresh.IdleExpiresAt.IsZero() {
		t.Fatalf("a live copy was not returned: %+v (ok %v)", fresh, ok)
	}
	cache.remove("live")
	if _, ok := cache.get("live", now); ok {
		t.Fatal("a removed copy was returned")
	}
}

// TestClusterOwnedObjects__lists_only_the_accounts_owned_kinds covers C-60's
// deletion precondition from the cluster itself: only the account's objects are
// listed, in a stable order (KOSD-TC-118 / KOSD-AC-58).
func TestClusterOwnedObjects__lists_only_the_accounts_owned_kinds(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{}
	for _, kind := range write.OwnedKinds() {
		plural, ok := api.ResourceName(kind)
		if !ok {
			t.Fatalf("kind %s has no resource name", kind)
		}
		listKinds[schema.GroupVersionResource{
			Group: api.Group, Version: "v1beta1", Resource: plural,
		}] = kind + "List"
	}
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds,
		ownedObject("Application", "web", "default", "alice"),
		ownedObject("Volume", "data", "default", "alice"),
		ownedObject("Application", "otherwise", "default", "bob"),
	)
	source := ClusterOwnedObjects{Dynamic: client}
	owned, err := source.ListOwned(ctx, "alice")
	if err != nil {
		t.Fatalf("list owned objects: %v", err)
	}
	want := []OwnedObject{
		{Kind: "Application", Namespace: "default", Name: "web"},
		{Kind: "Volume", Namespace: "default", Name: "data"},
	}
	if len(owned) != len(want) {
		t.Fatalf("owned = %+v, want %+v", owned, want)
	}
	for index := range want {
		if owned[index] != want[index] {
			t.Fatalf("owned[%d] = %+v, want %+v", index, owned[index], want[index])
		}
	}

	if _, err := (ClusterOwnedObjects{}).ListOwned(ctx, "alice"); !errors.Is(err, ErrOwnershipUnavailable) {
		t.Fatalf("an ownership source without a client = %v, want unavailable", err)
	}
}

// ownedObject is one kernel object whose spec.owner names an account.
func ownedObject(kind, name, namespace, owner string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       kind,
		"metadata":   map[string]any{"name": name, "namespace": namespace},
		"spec":       map[string]any{"owner": owner},
	}}
}

// TestDomainErrors__render_the_refusal keeps the thrown values readable for a
// log or a wrapped error (KOSD-TC-118 / KOSD-AC-58).
func TestDomainErrors__render_the_refusal(t *testing.T) {
	if message := (&ValidationError{Message: "角色必须是 Owner"}).Error(); message != "角色必须是 Owner" {
		t.Fatalf("validation error = %q", message)
	}
	if message := (&LockedError{Remaining: time.Minute}).Error(); message == "" {
		t.Fatal("a lock error rendered nothing")
	}
	if message := (&HasObjectsError{Objects: []OwnedObject{{Kind: "Volume"}}}).Error(); message == "" {
		t.Fatal("a has-objects error rendered nothing")
	}
}

// TestServiceNow__reads_the_configured_clock keeps response deadlines on the
// same instant the decisions used (KOSD-TC-117 / KOSD-AC-58).
func TestServiceNow__reads_the_configured_clock(t *testing.T) {
	service, clock := newTestService(t, &fakeOwned{})
	if !service.Now().Equal(clock.Now()) {
		t.Fatalf("service now = %s, want %s", service.Now(), clock.Now())
	}
}

// TestOpen__refuses_a_missing_path_and_an_unusable_directory keeps a
// misconfigured database from starting with a silent fallback (KOSD-TC-72 /
// KOSD-AC-36).
func TestOpen__refuses_a_missing_path_and_an_unusable_directory(t *testing.T) {
	ctx := context.Background()
	if _, err := Open(ctx, OpenOptions{}); err == nil {
		t.Fatal("a database without a path was opened")
	}
	directory := t.TempDir()
	blocking := directory + "/blocking"
	if err := os.WriteFile(blocking, []byte("x"), 0o600); err != nil {
		t.Fatalf("seed the blocking file: %v", err)
	}
	if _, err := Open(ctx, OpenOptions{Path: blocking + "/kos.db"}); err == nil {
		t.Fatal("a database under a plain file was opened")
	}
	if _, err := OpenReadOnly(ctx, directory+"/absent.db"); err == nil {
		t.Fatal("a read-only handle to a missing database was opened")
	}
}

// TestStoreAfterClose__reports_unavailability_instead_of_empty_success is C-61's
// store seam (KOSD-TC-117 / KOSD-AC-58): once the database stops answering, no
// read may be mistaken for an absent record and no write may be reported as
// stored.
func TestStoreAfterClose__reports_unavailability_instead_of_empty_success(t *testing.T) {
	ctx := context.Background()
	store := openPreflightStore(t)
	if err := store.Close(); err != nil {
		t.Fatalf("stop the database: %v", err)
	}
	notFound := func(label string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s with the database stopped reported success", label)
		}
		if errors.Is(err, ErrNotFound) {
			t.Fatalf("%s with the database stopped read as a missing record: %v", label, err)
		}
	}
	_, accountErr := store.UserByName(ctx, "owner")
	notFound("read an account", accountErr)
	_, ownerErr := store.FirstOwner(ctx)
	notFound("read the first Owner", ownerErr)
	_, usersErr := store.ListUsers(ctx)
	notFound("list accounts", usersErr)
	_, attemptErr := store.LoginAttempt(ctx, "owner")
	notFound("read login attempts", attemptErr)
	_, scopedErr := store.PreferencesOf(ctx, "owner", "demo.dock")
	notFound("read preferences of one domain", scopedErr)
	_, preferencesErr := store.Preferences(ctx, "owner")
	notFound("read preferences", preferencesErr)
	_, domainsErr := store.PreferenceDomains(ctx)
	notFound("read preference domains", domainsErr)
	_, valuesErr := store.SettingValues(ctx, "cluster", "")
	notFound("read setting values", valuesErr)
	_, auditErr := store.AuditEntries(ctx, 10)
	notFound("read the audit trail", auditErr)
	_, _, eventsErr := store.TerminalEvents(ctx, "session", 0, 10)
	notFound("read terminal events", eventsErr)
	_, windowErr := store.BootstrapWindow(ctx)
	notFound("read the claim window", windowErr)
	if err := store.SetSettingValue(ctx, "cluster", "", "key", "value"); err == nil {
		t.Fatal("a setting write into a stopped database reported success")
	}
	if err := store.AppendAudit(ctx, AuditEntry{OccurredAt: time.Now()}); err == nil {
		t.Fatal("an audit write into a stopped database reported success")
	}
	if err := store.AppendTerminalEvent(ctx, controlplane.TerminalEvent{OccurredAt: time.Now()}); err == nil {
		t.Fatal("a terminal event into a stopped database reported success")
	}
	if err := store.CreateUser(ctx, User{ID: "later", Username: "later", Role: write.RoleMember}); err == nil {
		t.Fatal("an account write into a stopped database reported success")
	}
	if _, _, err := store.UpdateUserState(ctx, "later", nil, nil); err == nil {
		t.Fatal("an account update into a stopped database reported success")
	}
	if err := store.DeleteUser(ctx, "later"); err == nil {
		t.Fatal("an account delete in a stopped database reported success")
	}
	if err := store.TouchSession(ctx, "digest", time.Now(), time.Now().Add(time.Hour)); err == nil {
		t.Fatal("a session touch in a stopped database reported success")
	}
	if err := store.DeleteSession(ctx, "digest"); err == nil {
		t.Fatal("a session delete in a stopped database reported success")
	}
	if _, err := store.RecordLoginFailure(ctx, "later", time.Now(), LoginFailureLimit, LoginLockDuration); err == nil {
		t.Fatal("a login failure into a stopped database reported success")
	}
	if err := store.ResetLoginAttempts(ctx, "later"); err == nil {
		t.Fatal("a login counter reset in a stopped database reported success")
	}
	if err := store.OpenBootstrapWindow(ctx, time.Now(), time.Now().Add(time.Hour)); err == nil {
		t.Fatal("a claim window in a stopped database reported success")
	}
	if _, err := store.ClaimFirstOwner(ctx, time.Now(), "digest"); err == nil {
		t.Fatal("a claim in a stopped database reported success")
	}
	if err := store.ExportTo(ctx, filepath.Join(t.TempDir(), "snapshot.db")); err == nil {
		t.Fatal("an export of a stopped database reported success")
	}
	if err := store.Ping(ctx); err == nil {
		t.Fatal("a stopped database answered a ping")
	}
}
