package identity

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsic404/kosd/pkg/apptoken"
)

// newPublisher builds the token table and its publisher over one clock and one
// installed-application resolver.
func newPublisher(t *testing.T, clock *testClock, installed InstalledApps) (*AppTokens, *TokenTable) {
	t.Helper()
	_, tokens := openTokenTable(t, clock, installed)
	published := NewTokenTable(tokens, t.TempDir(), nil)
	return tokens, published
}

// readPublished decodes the file the publisher wrote.
func readPublished(t *testing.T, published *TokenTable) publishedTable {
	t.Helper()
	raw, err := os.ReadFile(published.Path())
	if err != nil {
		t.Fatalf("read the published table: %v", err)
	}
	var document publishedTable
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatalf("decode the published table: %v", err)
	}
	return document
}

// issueOne mints one token for the fixture's application.
func issueOne(t *testing.T, tokens *AppTokens, windowID string) (string, time.Time) {
	t.Helper()
	value, expiresAt, err := tokens.Issue(context.Background(), apptoken.Binding{
		AppID:     "files",
		Extension: "files-ext",
		Account:   "owner",
		WindowID:  windowID,
		Origin:    "https://files.apps.example.test",
		Instance:  "install-1",
	})
	if err != nil {
		t.Fatalf("issue %s: %v", windowID, err)
	}
	return value, expiresAt
}

// TestPublishWritesTheLiveDigests checks the published document carries one
// digest per live token and never the token value (KOSD-C-14, KOSD-C-75).
func TestPublishWritesTheLiveDigests(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)}
	installed := fixedDeclarations{apps: map[string]string{"files": "https://files.apps.example.test"}}
	tokens, published := newPublisher(t, clock, installed)
	first, firstExpiry := issueOne(t, tokens, "window-a")
	second, secondExpiry := issueOne(t, tokens, "window-b")

	if err := published.Publish(context.Background()); err != nil {
		t.Fatalf("publish: %v", err)
	}
	document := readPublished(t, published)
	if len(document.Tokens) != 2 {
		t.Fatalf("published tokens = %+v, want both live tokens", document.Tokens)
	}
	seen := map[string]publishedToken{}
	for _, entry := range document.Tokens {
		seen[entry.WindowID] = entry
	}
	for window, want := range map[string]struct {
		value  string
		expiry time.Time
	}{"window-a": {first, firstExpiry}, "window-b": {second, secondExpiry}} {
		entry, found := seen[window]
		if !found {
			t.Fatalf("published table = %+v, want %s", document.Tokens, window)
		}
		if entry.Digest != appTokenDigest(want.value) {
			t.Fatalf("%s digest = %q, want the token's digest", window, entry.Digest)
		}
		if entry.AppID != "files" || entry.Account != "owner" || !entry.ExpiresAt.Equal(want.expiry) {
			t.Fatalf("%s entry = %+v, want the issued binding", window, entry)
		}
	}
	raw, err := os.ReadFile(published.Path())
	if err != nil {
		t.Fatalf("read the published bytes: %v", err)
	}
	for _, value := range []string{first, second} {
		if bytes.Contains(raw, []byte(value)) {
			t.Fatal("the published table carries a token value, want digests only (KOSD-C-14)")
		}
	}
}

// TestPublishFollowsChangesAndLeavesOutUnusableTokens checks the published copy
// follows issue and revoke, and drops expired entries and entries whose
// application left the installed set (KOSD-C-75).
func TestPublishFollowsChangesAndLeavesOutUnusableTokens(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)}
	installed := &mutableInstalls{apps: map[string]string{"files": "https://files.apps.example.test"}}
	tokens, published := newPublisher(t, clock, installed)
	changes := 0
	tokens.OnChange(func() { changes++ })

	_, _ = issueOne(t, tokens, "window-a")
	if changes != 1 {
		t.Fatalf("change callbacks after issue = %d, want 1", changes)
	}
	if err := published.Publish(context.Background()); err != nil {
		t.Fatalf("publish after issue: %v", err)
	}
	if document := readPublished(t, published); len(document.Tokens) != 1 {
		t.Fatalf("published tokens after issue = %+v, want the issued one", document.Tokens)
	}

	if err := tokens.RevokeWindow(context.Background(), "owner", "window-a"); err != nil {
		t.Fatalf("revoke the window: %v", err)
	}
	if changes != 2 {
		t.Fatalf("change callbacks after revoke = %d, want 2", changes)
	}
	if err := published.Publish(context.Background()); err != nil {
		t.Fatalf("publish after revoke: %v", err)
	}
	if document := readPublished(t, published); len(document.Tokens) != 0 {
		t.Fatalf("published tokens after revoke = %+v, want none", document.Tokens)
	}

	_, _ = issueOne(t, tokens, "window-b")
	installed.apps = map[string]string{}
	if err := published.Publish(context.Background()); err != nil {
		t.Fatalf("publish after uninstall: %v", err)
	}
	if document := readPublished(t, published); len(document.Tokens) != 0 {
		t.Fatalf("published tokens after uninstall = %+v, want none", document.Tokens)
	}

	installed.apps = map[string]string{"files": "https://files.apps.example.test"}
	_, expiry := issueOne(t, tokens, "window-c")
	clock.Advance(expiry.Sub(clock.Now()) + time.Second)
	if err := published.Publish(context.Background()); err != nil {
		t.Fatalf("publish after expiry: %v", err)
	}
	if document := readPublished(t, published); len(document.Tokens) != 0 {
		t.Fatalf("published tokens after expiry = %+v, want none", document.Tokens)
	}
}

// TestPublishReplacesThePreviousCopy checks one publish leaves exactly the
// published file behind and its replacement is what a reader decodes, so a data
// plane never reads a partial document (KOSD-C-86).
func TestPublishReplacesThePreviousCopy(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)}
	installed := fixedDeclarations{apps: map[string]string{"files": "https://files.apps.example.test"}}
	tokens, published := newPublisher(t, clock, installed)
	if err := published.Publish(context.Background()); err != nil {
		t.Fatalf("publish an empty table: %v", err)
	}
	_, _ = issueOne(t, tokens, "window-a")
	if err := published.Publish(context.Background()); err != nil {
		t.Fatalf("publish the issued token: %v", err)
	}
	entries, err := os.ReadDir(filepath.Dir(published.Path()))
	if err != nil {
		t.Fatalf("read the published directory: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != TokenTableFile {
		t.Fatalf("published directory = %v, want only %s", entries, TokenTableFile)
	}
	if document := readPublished(t, published); len(document.Tokens) != 1 {
		t.Fatalf("published tokens = %+v, want the issued one", document.Tokens)
	}
}

// TestFailedPublishWithdrawsTheRevokedDigest checks a rewrite that fails after a
// revoke does not leave the old digest published, so a data plane answers
// unavailable instead of accepting a token the control plane already refused
// (KOSD-C-75, KOSD-C-86).
func TestFailedPublishWithdrawsTheRevokedDigest(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)}
	installed := fixedDeclarations{apps: map[string]string{"files": "https://files.apps.example.test"}}
	tokens, published := newPublisher(t, clock, installed)
	t.Cleanup(published.Stop)
	value, _ := issueOne(t, tokens, "window-a")
	if err := published.Publish(context.Background()); err != nil {
		t.Fatalf("publish the issued token: %v", err)
	}
	digest := appTokenDigest(value)
	dir := filepath.Dir(published.Path())
	if os.Geteuid() == 0 {
		t.Skip("a privileged account ignores the directory mode, so the rewrite cannot fail")
	}
	if err := tokens.RevokeWindow(context.Background(), "owner", "window-a"); err != nil {
		t.Fatalf("revoke the window: %v", err)
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatalf("make the published directory read-only: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })

	published.Refresh()

	raw, err := os.ReadFile(published.Path())
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("read the withdrawn table: %v", err)
	}
	if bytes.Contains(raw, []byte(digest)) {
		t.Fatal("the revoked digest is still published, so a data plane keeps accepting it")
	}
	var document publishedTable
	if json.Unmarshal(raw, &document) == nil && len(document.Tokens) != 0 {
		t.Fatalf("withdrawn table = %+v, want no resolvable token", document.Tokens)
	}
}

// TestFailedPublishRetriesUntilTheDirectoryIsWritable checks the publisher
// republishes on its own after a failed write, so a transient failure heals
// without waiting for another change.
func TestFailedPublishRetriesUntilTheDirectoryIsWritable(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)}
	installed := fixedDeclarations{apps: map[string]string{"files": "https://files.apps.example.test"}}
	tokens, published := newPublisher(t, clock, installed)
	t.Cleanup(published.Stop)
	_, _ = issueOne(t, tokens, "window-a")
	dir := filepath.Dir(published.Path())
	if os.Geteuid() == 0 {
		t.Skip("a privileged account ignores the directory mode, so the rewrite cannot fail")
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatalf("make the published directory read-only: %v", err)
	}
	published.Refresh()
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatalf("restore the published directory: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		raw, err := os.ReadFile(published.Path())
		var document publishedTable
		if err == nil && json.Unmarshal(raw, &document) == nil && len(document.Tokens) == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the publisher did not republish after the directory became writable: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// mutableInstalls answers the installed-application seam from a map a case can
// change, so it can simulate an uninstall.
type mutableInstalls struct {
	apps map[string]string
}

// AppOrigin implements identity.InstalledApps.
func (m *mutableInstalls) AppOrigin(_, appID string) (string, bool) {
	origin, ok := m.apps[appID]
	return origin, ok
}

// AppInstance implements identity.InstalledApps.
func (m *mutableInstalls) AppInstance(_, appID string) (string, bool) {
	_, ok := m.apps[appID]
	return "install-1", ok
}
