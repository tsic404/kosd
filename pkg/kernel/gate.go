package kernel

import (
	"net/http"

	"github.com/tsic404/kosd/pkg/access"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/legacyremoval"
	"github.com/tsic404/kosd/pkg/pages"
)

// Gate is the HTTP root one control-plane process serves: the health probe, the
// terminal token routes, and the account surface that verifies a window
// application token before any domain read (KOSD-C-56, KOSD-C-86, KOSD-C-91).
// The binary and the acceptance case assemble it through this one type, so a
// deployment that falls back to the session-only gate fails that case instead
// of passing it.
type Gate struct {
	// Accounts is the account service the gate authenticates sessions with.
	Accounts *identity.Service
	// Tokens is the application-token table the gate verifies window tokens
	// against and the issuer writes.
	Tokens *identity.AppTokens
	// Policy is the authorization rule set the issuer binds a token to.
	Policy *access.Policy
	// Domain serves the domain API and the terminal routes behind the gate.
	Domain *controlplane.Server
	// Pages refuses write methods on the page read routes ahead of the gate.
	Pages *pages.API
	// LegacyRemoval is the KOSD-C-104 trusted entry. It authenticates the
	// original console session cookie itself and must sit ahead of the bearer
	// account gate (KOSD-C-132, KOSD-C-136).
	LegacyRemoval http.Handler
	// Next is the handler the account gate falls through to: the product
	// surfaces and the domain API.
	Next http.Handler
}

// Handler mounts the root handler of the process.
func (g Gate) Handler() http.Handler {
	issuer := identity.NewAppTokenIssuer(g.Accounts, g.Tokens, g.Policy)
	accountsAPI := identity.NewAPIWithAppTokens(g.Accounts, g.Tokens, issuer).Handler(g.Next)
	root := http.NewServeMux()
	// The health endpoint is the probe surface: it answers before any session
	// exists, so it is served ahead of the account gate (KOSD-C-56, KOSD-C-57).
	root.Handle("GET /api/v1/system/health", g.Domain.Handler())
	// A terminal token is the only credential the attach and input routes
	// accept, so they sit ahead of the console gate (KOSD-C-91).
	root.Handle("POST /api/v1/terminal/sessions/{sessionId}/attach", g.Domain.TerminalPublicHandler())
	root.Handle("POST /api/v1/terminal/sessions/{sessionId}/input", g.Domain.TerminalPublicHandler())
	if g.LegacyRemoval != nil {
		root.Handle(legacyremoval.SelectionsPath, g.LegacyRemoval)
		root.Handle(legacyremoval.ExchangePath, g.LegacyRemoval)
		root.Handle(legacyremoval.RequestsPath, g.LegacyRemoval)
		root.Handle(legacyremoval.RequestPrefix, g.LegacyRemoval)
	}
	root.Handle("/", g.Pages.RefuseWrites(accountsAPI))
	return root
}
