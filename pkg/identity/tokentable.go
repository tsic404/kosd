package identity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/tsic404/kosd/pkg/apptoken"
)

// TokenTableFile is the file the control plane publishes under the injected
// directory. The data plane's manifest mounts the same directory and reads this
// name (KOSD-C-86).
const TokenTableFile = "tokens.json"

const (
	// publishRetryFloor is the delay before the first republish after a failed
	// write; each further attempt doubles it.
	publishRetryFloor = 200 * time.Millisecond
	// publishRetryCeiling caps that delay.
	publishRetryCeiling = 5 * time.Second
)

// publishedTable is the document a data plane reads: one entry per live token.
type publishedTable struct {
	// Tokens lists the digests the control plane currently accepts.
	Tokens []publishedToken `json:"tokens"`
}

// publishedToken is one live token as the data plane judges it. It carries the
// digest, never the value, so the file is not a usable credential (KOSD-C-14).
type publishedToken struct {
	// Digest is the lowercase hex SHA-256 of the token value.
	Digest string `json:"digest"`
	// AppID is the application the token belongs to.
	AppID string `json:"appId"`
	// Account is the account that opened the window.
	Account string `json:"account"`
	// WindowID is the window instance the token is bound to.
	WindowID string `json:"windowId"`
	// ExpiresAt is the moment the token stops being usable.
	ExpiresAt time.Time `json:"expiresAt"`
}

// TokenTable publishes the control plane's live token digests into the
// directory a data plane reads. The control plane is the only writer and the
// only authority: the file is a copy it rewrites after every change, and its
// entries are the ones the control plane would accept right now, so a closed,
// signed-out, uninstalled or expired token stops resolving in both processes
// (KOSD-C-75, KOSD-C-86).
type TokenTable struct {
	tokens *AppTokens
	dir    string
	log    *slog.Logger
	// mu serializes the writers, so one refresh never renames a file another
	// refresh is still filling.
	mu sync.Mutex
	// retrying marks the single background loop that republishes after a
	// failed write.
	retrying bool
	// stopped ends that loop; Stop closes it.
	stopped chan struct{}
	stop    sync.Once
}

// NewTokenTable builds the publisher over the control-plane token table. An
// empty directory disables publishing; a nil log discards write failures.
func NewTokenTable(tokens *AppTokens, dir string, log *slog.Logger) *TokenTable {
	return &TokenTable{tokens: tokens, dir: dir, log: log, stopped: make(chan struct{})}
}

// Path is the published file. An unpublished table answers the empty string.
func (t *TokenTable) Path() string {
	if t == nil || t.dir == "" {
		return ""
	}
	return filepath.Join(t.dir, TokenTableFile)
}

// Publish rewrites the file from the current table. The write goes to a
// temporary file in the same directory and is renamed over the published name,
// so a reader sees either the previous table or the new one, never a partial
// document (KOSD-C-86).
func (t *TokenTable) Publish(ctx context.Context) error {
	if t == nil || t.tokens == nil || t.dir == "" {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	entries, err := t.tokens.publishable(ctx)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(publishedTable{Tokens: entries})
	if err != nil {
		return fmt.Errorf("identity: encode the published token table: %w", err)
	}
	if err := os.MkdirAll(t.dir, 0o755); err != nil {
		return fmt.Errorf("identity: create the published token directory: %w", err)
	}
	file, err := os.CreateTemp(t.dir, TokenTableFile+".*")
	if err != nil {
		return fmt.Errorf("identity: create the published token table: %w", err)
	}
	tmp := file.Name()
	defer func() { _ = os.Remove(tmp) }()
	if _, err := file.Write(raw); err != nil {
		_ = file.Close()
		return fmt.Errorf("identity: write the published token table: %w", err)
	}
	// The data plane mounts the directory read-only under another account, so
	// the file must be world-readable and the directory traversable.
	if err := file.Chmod(0o644); err != nil {
		_ = file.Close()
		return fmt.Errorf("identity: set the published token table's mode: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("identity: flush the published token table: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("identity: close the published token table: %w", err)
	}
	if err := os.Rename(tmp, t.Path()); err != nil {
		return fmt.Errorf("identity: replace the published token table: %w", err)
	}
	return nil
}

// Refresh publishes the table after a change. A rewrite that fails withdraws
// the published copy and retries with backoff: the file is what a data plane
// judges on, so a stale copy would keep revoked, signed-out, uninstalled and
// expired tokens resolvable while the control plane already refuses them
// (KOSD-C-75, KOSD-C-86).
func (t *TokenTable) Refresh() {
	if t == nil || t.tokens == nil || t.dir == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := t.Publish(ctx); err != nil {
		t.withdraw(err)
	}
}

// withdraw takes the published copy away after a failed rewrite. Removing it
// makes every data-plane check answer unavailable instead of resolving a digest
// the control plane no longer accepts; a directory that refuses the removal has
// the file truncated in place, which no longer decodes either (KOSD-C-86).
func (t *TokenTable) withdraw(cause error) {
	if t.log != nil {
		t.log.Error("publish the data-plane token table", "error", cause)
	}
	if err := os.Remove(t.Path()); err != nil && !errors.Is(err, os.ErrNotExist) {
		if truncateErr := os.Truncate(t.Path(), 0); truncateErr != nil && !errors.Is(truncateErr, os.ErrNotExist) && t.log != nil {
			t.log.Error("withdraw the published token table", "remove", err, "truncate", truncateErr)
		}
	}
	t.scheduleRetry()
}

// scheduleRetry starts the one background loop that republishes after a
// failure, so a transient error heals without waiting for the next install
// pass and a persistent one keeps being retried.
func (t *TokenTable) scheduleRetry() {
	t.mu.Lock()
	if t.retrying || t.stopping() {
		t.mu.Unlock()
		return
	}
	t.retrying = true
	t.mu.Unlock()
	go t.retryLoop()
}

// retryLoop republishes with a doubling delay until it succeeds or the
// publisher stops.
func (t *TokenTable) retryLoop() {
	defer func() {
		t.mu.Lock()
		t.retrying = false
		t.mu.Unlock()
	}()
	delay := publishRetryFloor
	for {
		select {
		case <-t.stopped:
			return
		case <-time.After(delay):
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := t.Publish(ctx)
		cancel()
		if err == nil {
			if t.log != nil {
				t.log.Info("published the data-plane token table after a failed attempt")
			}
			return
		}
		if t.log != nil {
			t.log.Error("retry publishing the data-plane token table", "error", err)
		}
		if delay < publishRetryCeiling {
			delay *= 2
			if delay > publishRetryCeiling {
				delay = publishRetryCeiling
			}
		}
	}
}

// Stop ends the retry loop. The publisher stays usable afterwards; only the
// background republishing stops.
func (t *TokenTable) Stop() {
	if t == nil || t.stopped == nil {
		return
	}
	t.stop.Do(func() { close(t.stopped) })
}

// stopping reports whether Stop already ended the retry loop.
func (t *TokenTable) stopping() bool {
	select {
	case <-t.stopped:
		return true
	default:
		return false
	}
}

// publishable lists the entries the control plane would accept now: a row whose
// deadline passed, whose application was uninstalled, or whose install instance
// was replaced is left out, exactly as Verify refuses it (KOSD-C-75,
// KOSD-C-86). An unreadable row is left out too: the data plane must not accept
// a binding the control plane cannot vouch for.
func (a *AppTokens) publishable(ctx context.Context) ([]publishedToken, error) {
	rows, err := a.db.QueryContext(ctx,
		`SELECT digest, app_id, account, window_id, binding, expires_at FROM app_tokens ORDER BY digest`)
	if err != nil {
		return nil, fmt.Errorf("identity: read the application-token table: %w", err)
	}
	defer rows.Close()
	now := a.now()
	entries := make([]publishedToken, 0, 8)
	for rows.Next() {
		var (
			digest, appID, account, windowID, payload string
			expiresAt                                 int64
		)
		if err := rows.Scan(&digest, &appID, &account, &windowID, &payload, &expiresAt); err != nil {
			return nil, fmt.Errorf("identity: read an application token: %w", err)
		}
		deadline := fromMillis(expiresAt)
		if !now.Before(deadline) {
			continue
		}
		if a.installed != nil {
			var binding apptoken.Binding
			if err := json.Unmarshal([]byte(payload), &binding); err != nil {
				continue
			}
			if _, ok := a.installed.AppOrigin(binding.Extension, appID); !ok {
				continue
			}
			if instance, ok := a.installed.AppInstance(binding.Extension, appID); ok && instance != binding.Instance {
				continue
			}
		}
		entries = append(entries, publishedToken{
			Digest:    digest,
			AppID:     appID,
			Account:   account,
			WindowID:  windowID,
			ExpiresAt: deadline,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("identity: read the application-token table: %w", err)
	}
	return entries, nil
}
