package harness

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsic404/kos-sdk/manifest"

	"github.com/tsic404/kosd/pkg/apps"
	"github.com/tsic404/kosd/pkg/catalogue"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/pages"
	"github.com/tsic404/kosd/pkg/panel"
	"github.com/tsic404/kosd/pkg/settings"
	"github.com/tsic404/kosd/pkg/write"
)

// RegistrySource is the contribution projection every surface of the shell
// reads. One API process outlives any single install pass, so the projection is
// replaced in place whenever a pass finishes (C-28).
type RegistrySource struct {
	mu       sync.RWMutex
	registry *extension.Registry
}

// Publish replaces the projection with the one an install pass produced.
func (r *RegistrySource) Publish(registry *extension.Registry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.registry = registry
}

// current reads the published projection.
func (r *RegistrySource) current() *extension.Registry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.registry
}

// ObjectClass resolves one served extension class (C-19).
func (r *RegistrySource) ObjectClass(group, kind string) (controlplane.ExtensionObjectClass, bool) {
	return r.current().ObjectClass(group, kind)
}

// Settings returns the loaded setting items.
func (r *RegistrySource) Settings() []extension.Setting {
	return r.current().Settings()
}

// Pages returns the loaded pages (C-22).
func (r *RegistrySource) Pages() []extension.Page {
	return r.current().Pages()
}

// Apps returns the loaded window applications (C-18, KOSD-C-73).
func (r *RegistrySource) Apps() []extension.InstalledApp {
	return r.current().Apps()
}

// PageFor resolves one page a session role may see (C-22).
func (r *RegistrySource) PageFor(id string, role write.Role) (extension.Page, bool) {
	return r.current().PageFor(id, role)
}

// PageContributor returns the verified component that contributed the resolved
// page (KOSD-C-53).
func (r *RegistrySource) PageContributor(id string, role write.Role) (string, bool) {
	return r.current().PageContributor(id, role)
}

// Setting resolves one setting item.
func (r *RegistrySource) Setting(id string) (extension.Setting, bool) {
	return r.current().Setting(id)
}

// CatalogueSources returns the loaded catalogue sources.
func (r *RegistrySource) CatalogueSources() []extension.CatalogueSource {
	return r.current().CatalogueSources()
}

// Capabilities returns the capability catalogue.
func (r *RegistrySource) Capabilities() []extension.Capability {
	return r.current().Capabilities()
}

// PreferenceKeys returns the preference keys one extension declared.
func (r *RegistrySource) PreferenceKeys(identifier string) ([]string, bool) {
	return r.current().PreferenceKeys(identifier)
}

// Shell is the control plane the panel talks to: the account middleware guards
// the resource API, the settings domain, the catalogue and the page shell over
// one database and one cluster (C-12, C-22, C-23, C-24, C-27, C-63).
type Shell struct {
	// Cluster is the acceptance cluster.
	Cluster *Cluster
	// Accounts is the account surface; its HTTP client reaches the shell.
	Accounts *Identity
	// Registry is the projection install passes publish into.
	Registry *RegistrySource
	// Server is the resource API.
	Server *controlplane.Server
	// Settings is the settings domain.
	Settings *settings.Service
	// Catalogue is the catalogue domain.
	Catalogue *catalogue.Service
	// Pages is the page shell.
	Pages *pages.Service
	// Apps is the window application projection (C-73).
	Apps *apps.Service
	// Logs is everything the control plane logged during the case; C-14's
	// sensitivity boundary reads it.
	Logs *bytes.Buffer
}

// StartShell serves the composed control plane over the cluster, with no
// contributions active until a case publishes an install result. configure may
// set the process seams a case judges, such as the installed packages or the
// account source; it never supplies a product reader, so the pages a case reads
// are the ones the production assembly registers.
func (c *Cluster) StartShell(t *testing.T, configure ...func(*panel.Config)) *Shell {
	t.Helper()
	registry := &RegistrySource{}
	surface := OpenIdentity(t, nil, func(config *identity.Config) {
		config.Preferences = registry
	})
	catalogueService := catalogue.New(registry, c.Dynamic)
	logs := &bytes.Buffer{}
	server, err := controlplane.New(controlplane.Config{
		Dynamic:    c.Dynamic,
		Extensions: registry,
		Catalogue:  catalogueService,
		Authorizer: identity.Authorizer{},
		Log:        slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	t.Cleanup(server.Close)

	settingsService := settings.New(registry, surface.Store, settings.Config{Auditor: surface.Trail})
	// No component is active until a case publishes an install result, so the
	// shell starts without pages; a page declaring a server source answers
	// capability-missing until the case installs the product that owns it
	// (C-22, C-53). The panel is assembled by the same entry the production
	// process calls, so the registered readers are the production ones.
	panelConfig := panel.Config{
		Dynamic:      c.Dynamic,
		Audit:        surface.Store,
		Now:          surface.Clock.Now,
		Catalogue:    catalogueService,
		Settings:     settingsService,
		Members:      storeMembers{store: surface.Store},
		Terminal:     server,
		Applications: func() []manifest.AppManifest { return panel.WindowApplications(registry.Apps()) },
	}
	for _, apply := range configure {
		apply(&panelConfig)
	}
	pagesService := panel.New(registry, panelConfig)
	appsService := apps.New(registry)
	settingsHandler := settings.NewAPI(settingsService).Handler()
	catalogueHandler := catalogue.NewAPI(catalogueService).Handler()
	pagesAPI := pages.NewAPI(pagesService, identity.Authorizer{})
	appsHandler := apps.NewAPI(appsService).Handler()

	mux := http.NewServeMux()
	mux.Handle("/api/v1/settings", settingsHandler)
	mux.Handle("/api/v1/settings/", settingsHandler)
	mux.Handle("/api/v1/catalogue/", catalogueHandler)
	mux.Handle("/api/v1/pages", pagesAPI.Handler())
	mux.Handle("/api/v1/pages/", pagesAPI.Handler())
	mux.Handle("/api/v1/apps", appsHandler)
	mux.Handle("/", server.Handler())
	surface.ServeWith(t, pagesAPI.RefuseWrites, mux)

	return &Shell{
		Cluster:   c,
		Accounts:  surface,
		Registry:  registry,
		Server:    server,
		Settings:  settingsService,
		Catalogue: catalogueService,
		Pages:     pagesService,
		Apps:      appsService,
		Logs:      logs,
	}
}

// PageAction resolves one action a page declares and fills its {name} and
// {namespace} placeholders. Taking the path from the declaration keeps a case
// from calling an address the page does not offer (C-22).
func PageAction(t *testing.T, page extension.Page, id, name, namespace string) (method, path string) {
	t.Helper()
	for _, action := range page.Actions {
		if action.ID != id {
			continue
		}
		path = strings.ReplaceAll(action.Path, "{name}", name)
		path = strings.ReplaceAll(path, "{namespace}", namespace)
		if strings.Contains(path, "{") {
			t.Fatalf("action %s of page %s leaves a placeholder unfilled: %s", id, page.ID, path)
		}
		return action.Method, path
	}
	t.Fatalf("page %s declares no action %s", page.ID, id)
	return "", ""
}

// Use publishes the projection one install pass produced; every surface reads
// the contributions active now.
func (s *Shell) Use(installation *extension.Installation) {
	s.Registry.Publish(installation.Registry())
}

// Retention is the sink an install pass settles preference data through.
func (s *Shell) Retention() extension.PreferenceRetention { return s.Accounts.Service }

// SignInOwner bootstraps the first Owner, replaces its one-time password and
// returns a session token.
func (s *Shell) SignInOwner(t *testing.T, username, password string) string {
	t.Helper()
	oneTime := s.Accounts.BootstrapOwner(t, username)
	token, _ := s.Accounts.SignIn(t, username, oneTime)
	s.Accounts.ChangePassword(t, token, oneTime, password)
	return token
}

// Account creates a further account with a role and returns a usable token.
func (s *Shell) Account(t *testing.T, ownerToken, username, password string, role write.Role) string {
	t.Helper()
	status, body := s.Call(t, http.MethodPost, "/api/v1/accounts", map[string]any{
		"username": username, "role": string(role),
	}, ownerToken)
	if status != http.StatusCreated {
		t.Fatalf("create account %s: status %d, body %v", username, status, body)
	}
	oneTime, _ := body["oneTimePassword"].(string)
	if oneTime == "" {
		t.Fatalf("create account %s returned no one-time password: %v", username, body)
	}
	token, _ := s.Accounts.SignIn(t, username, oneTime)
	s.Accounts.ChangePassword(t, token, oneTime, password)
	token, _ = s.Accounts.SignIn(t, username, password)
	return token
}

// Call sends one authenticated request to the shell.
func (s *Shell) Call(t *testing.T, method, path string, body any, token string) (int, map[string]any) {
	t.Helper()
	headers := map[string]string{"Authorization": "Bearer " + token}
	return s.Accounts.HTTP.Call(t, method, path, body, headers)
}

// SyncCatalogue writes the definitions the active sources offer.
func (s *Shell) SyncCatalogue(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := s.Catalogue.Sync(ctx); err != nil {
		t.Fatalf("catalogue sync: %v", err)
	}
}

// storeMembers reads the accounts the user page shows from the control-plane
// database (SETTINGS-C-1).
type storeMembers struct {
	store *identity.Store
}

// ListAccounts implements kossettings.MemberSource.
func (m storeMembers) ListAccounts(ctx context.Context) ([]identity.Account, error) {
	users, err := m.store.ListUsers(ctx)
	if err != nil {
		return nil, err
	}
	accounts := make([]identity.Account, 0, len(users))
	for _, user := range users {
		accounts = append(accounts, identity.Account{
			Username:           user.Username,
			Role:               user.Role,
			Disabled:           user.Disabled,
			MustChangePassword: user.MustChangePassword,
			CreatedAt:          user.CreatedAt,
		})
	}
	return accounts, nil
}
