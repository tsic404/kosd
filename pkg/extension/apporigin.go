package extension

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"strings"

	"github.com/tsic404/kosd/pkg/apptoken"
	"github.com/tsic404/kosd/pkg/windowrouting"
)

// ConsoleOriginEnv is the deployment configuration key that names the console
// HTTPS origin (KOSD-C-130, KOSD-C-137).
const ConsoleOriginEnv = "KOSD_CONSOLE_ORIGIN"

// ParseConsoleOrigin validates the deployment's KOSD_CONSOLE_ORIGIN value. An
// empty string means unconfigured; any other value must be the exact
// browser-serialized HTTPS origin C-137 fixes.
func ParseConsoleOrigin(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	if strings.TrimSpace(raw) != raw {
		return "", fmt.Errorf("%s is not a canonical HTTPS origin", ConsoleOriginEnv)
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil ||
		parsed.Path != "" || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", fmt.Errorf("%s must be a browser-serialized HTTPS origin with no path, query, fragment, credentials or whitespace", ConsoleOriginEnv)
	}
	canonical := apptoken.NormalizeOrigin(raw)
	if canonical == "" || canonical != raw {
		return "", fmt.Errorf("%s must be the browser-serialized HTTPS origin (lower-case scheme and host, default port omitted)", ConsoleOriginEnv)
	}
	return canonical, nil
}

// originHost returns the lower-case host name of a canonical origin, without
// the port, so a console host cannot be reused on another port (KOSD-C-130).
func originHost(origin string) string {
	parsed, err := url.Parse(origin)
	if err != nil {
		return ""
	}
	host := strings.ToLower(parsed.Hostname())
	if host == "" {
		return ""
	}
	if strings.Contains(host, ":") {
		return "[" + host + "]"
	}
	return host
}

// appDeclaredOrigins is one application's resolved origins and backend facts.
type appDeclaredOrigins struct {
	entryOrigin   string
	backendOrigin string
	backendHTTP   bool
}

// resolveAppOrigins checks one application declaration against KOSD-C-130 and
// returns the origins it claims. A problem names the field it belongs to.
func resolveAppOrigins(app App) (appDeclaredOrigins, []string) {
	var problems []string
	entryOrigin := apptoken.NormalizeOrigin(app.Entry)
	if entryOrigin == "" || !strings.HasPrefix(entryOrigin, "https://") {
		problems = append(problems, "entry must be an absolute https origin")
		entryOrigin = ""
	}
	resolved := appDeclaredOrigins{entryOrigin: entryOrigin}
	if app.Backend == nil || app.Backend.Type != "http" {
		return resolved, problems
	}
	resolved.backendHTTP = true
	health := strings.TrimSpace(app.Backend.Health)
	if health == "" {
		problems = append(problems, "backend.health is required when backend.type is http")
		return resolved, problems
	}
	parsed, err := url.Parse(health)
	if err != nil || !strings.EqualFold(parsed.Scheme, "https") || parsed.Hostname() == "" {
		problems = append(problems, "backend.health must be an absolute https URL")
		return resolved, problems
	}
	if parsed.User != nil {
		problems = append(problems, "backend.health must not carry credentials")
	}
	if reservedAssetPath(parsed.Path) {
		problems = append(problems, "backend.health path must not occupy the reserved /app-assets path")
	}
	origin := apptoken.NormalizeOrigin(health)
	if origin == "" || !strings.HasPrefix(origin, "https://") {
		problems = append(problems, "backend.health must declare an https origin")
		return resolved, problems
	}
	resolved.backendOrigin = origin
	return resolved, problems
}

// reservedAssetPath reports whether a health path occupies /app-assets or a
// subtree below it (KOSD-C-130).
func reservedAssetPath(path string) bool {
	if path == "" {
		return false
	}
	if path == "/app-assets" || strings.HasPrefix(path, "/app-assets/") {
		return true
	}
	return false
}

// applyAppOrigins enforces the KOSD-C-130 activation rules on the apps that
// reached the registry: the console origin must be configured, neither field
// may reuse the console origin or its host, and no two active applications may
// claim the same entry or backend origin. A rejected application is removed
// from the effective contributions and reported as an Apps class problem; the
// component's other classes stay active.
func applyAppOrigins(active []activated, effective map[string]Contributions, conflicts map[string][]ClassProblem, consoleOrigin string, enforce bool) (map[string]map[string]string, map[string]map[string]string, map[string]map[string]string, map[string]bool) {
	origins := map[string]map[string]string{}
	backends := map[string]map[string]string{}
	instances := map[string]map[string]string{}
	rejected := map[string]bool{}
	if !enforce {
		for _, component := range active {
			for _, app := range effective[component.name].Apps {
				origin := entryOrigin(app.Entry)
				if origin == "" {
					continue
				}
				if origins[component.loaded.Identifier] == nil {
					origins[component.loaded.Identifier] = map[string]string{}
				}
				origins[component.loaded.Identifier][app.ID] = origin
				if instances[component.loaded.Identifier] == nil {
					instances[component.loaded.Identifier] = map[string]string{}
				}
				instances[component.loaded.Identifier][app.ID] = component.uid
				if app.Backend != nil && app.Backend.Type == "http" {
					if backend := entryOrigin(app.Backend.Health); backend != "" {
						if backends[component.loaded.Identifier] == nil {
							backends[component.loaded.Identifier] = map[string]string{}
						}
						backends[component.loaded.Identifier][app.ID] = backend
					}
				}
			}
		}
		return origins, backends, instances, rejected
	}
	consoleHost := originHost(consoleOrigin)
	type claim struct {
		owner string
		field string
	}
	claimed := map[string]claim{}
	for _, component := range active {
		entry := effective[component.name]
		if len(entry.Apps) == 0 {
			continue
		}
		kept := make([]App, 0, len(entry.Apps))
		for _, app := range entry.Apps {
			resolved, problems := resolveAppOrigins(app)
			owner := component.loaded.Identifier + "/" + app.ID
			if consoleOrigin == "" {
				problems = append(problems, ConsoleOriginEnv+" is not configured, so no App contribution can activate")
			} else {
				if resolved.entryOrigin != "" && (resolved.entryOrigin == consoleOrigin || originHost(resolved.entryOrigin) == consoleHost) {
					problems = append(problems, "entry must not use the console origin or its host")
				}
				if resolved.backendOrigin != "" && (resolved.backendOrigin == consoleOrigin || originHost(resolved.backendOrigin) == consoleHost) {
					problems = append(problems, "backend.health must not use the console origin or its host")
				}
			}
			fields := []struct {
				name   string
				origin string
			}{
				{"entry", resolved.entryOrigin},
				{"backend.health", resolved.backendOrigin},
			}
			for _, candidate := range fields {
				if candidate.origin == "" {
					continue
				}
				if existing, taken := claimed[candidate.origin]; taken && existing.owner != owner {
					problems = append(problems, candidate.name+" origin "+candidate.origin+" is already used by "+existing.owner)
				}
			}
			if len(problems) > 0 {
				rejected[component.uid+"|"+app.ID] = true
				conflicts[component.name] = append(conflicts[component.name], ClassProblem{
					Class: ClassApps,
					Items: []string{fmt.Sprintf("app %s: %s", app.ID, strings.Join(problems, "; "))},
				})
				continue
			}
			for _, candidate := range fields {
				if candidate.origin == "" {
					continue
				}
				if _, taken := claimed[candidate.origin]; !taken {
					claimed[candidate.origin] = claim{owner: owner, field: candidate.name}
				}
			}
			kept = append(kept, app)
			if origins[component.loaded.Identifier] == nil {
				origins[component.loaded.Identifier] = map[string]string{}
			}
			origins[component.loaded.Identifier][app.ID] = resolved.entryOrigin
			if instances[component.loaded.Identifier] == nil {
				instances[component.loaded.Identifier] = map[string]string{}
			}
			instances[component.loaded.Identifier][app.ID] = component.uid
			if resolved.backendOrigin != "" {
				if backends[component.loaded.Identifier] == nil {
					backends[component.loaded.Identifier] = map[string]string{}
				}
				backends[component.loaded.Identifier][app.ID] = resolved.backendOrigin
			}
		}
		entry.Apps = kept
		effective[component.name] = entry
	}
	return origins, backends, instances, rejected
}

// reconcileAppClaims commits the candidate origins to the authoritative
// registry (KOSD-C-130). Only applications the registry accepts remain in
// effect; a conflict or an unreadable registry is a ClassApps problem naming
// the field and the owning application.
func reconcileAppClaims(ctx context.Context, store windowrouting.ClaimStore, active []activated, effective map[string]Contributions, conflicts map[string][]ClassProblem, origins, backends, instances map[string]map[string]string, rejected map[string]bool) (map[string]map[string]string, map[string]map[string]string, map[string]map[string]string) {
	type appRef struct {
		component string
		uid       string
		appID     string
	}
	refs := map[string]appRef{}
	requests := make([]windowrouting.ClaimRequest, 0)
	identifiers := map[string]string{}
	for _, component := range active {
		identifier := component.loaded.Identifier
		identifiers[component.uid] = identifier
		for _, app := range effective[component.name].Apps {
			key := component.uid + "|" + app.ID
			refs[key] = appRef{component: component.name, uid: component.uid, appID: app.ID}
			requests = append(requests, windowrouting.ClaimRequest{
				ComponentUID:  component.uid,
				PackageDigest: component.digest,
				AppID:         app.ID,
				EntryOrigin:   origins[identifier][app.ID],
				BackendOrigin: backends[identifier][app.ID],
			})
		}
	}
	for key := range rejected {
		parts := strings.SplitN(key, "|", 2)
		if len(parts) != 2 {
			continue
		}
		requests = append(requests, windowrouting.ClaimRequest{
			ComponentUID: parts[0],
			AppID:        parts[1],
			Rejected:     true,
		})
	}
	accepted, claimConflicts, err := windowrouting.ReconcileClaims(ctx, store, requests)
	if err != nil {
		if len(refs) == 0 {
			return origins, backends, instances
		}
		byComponent := map[string][]string{}
		for _, ref := range refs {
			byComponent[ref.component] = append(byComponent[ref.component],
				fmt.Sprintf("app %s: origin claim registry is unavailable: %v", ref.appID, err))
			dropApp(effective, ref.component, ref.appID)
		}
		appendClaimProblems(conflicts, byComponent)
		o, b, i, _ := applyAppOrigins(active, effective, conflicts, "", false)
		return o, b, i
	}
	byComponent := map[string][]string{}
	for key, ref := range refs {
		if accepted[key] {
			continue
		}
		items := make([]string, 0)
		for _, conflict := range claimConflicts {
			if conflict.ComponentUID == ref.uid && conflict.AppID == ref.appID {
				owner := conflict.Owner
				if parts := strings.SplitN(conflict.Owner, "/", 2); len(parts) == 2 {
					if identifier, known := identifiers[parts[0]]; known {
						owner = identifier + "/" + parts[1]
					}
				}
				items = append(items, fmt.Sprintf("%s origin %s is already used by %s", conflict.Field, conflict.Origin, owner))
			}
		}
		if len(items) == 0 {
			items = append(items, "origin claim was not accepted")
		}
		sort.Strings(items)
		byComponent[ref.component] = append(byComponent[ref.component],
			fmt.Sprintf("app %s: %s", ref.appID, strings.Join(items, "; ")))
		dropApp(effective, ref.component, ref.appID)
	}
	appendClaimProblems(conflicts, byComponent)
	o, b, i, _ := applyAppOrigins(active, effective, conflicts, "", false)
	return o, b, i
}

func dropApp(effective map[string]Contributions, component, appID string) {
	entry := effective[component]
	kept := make([]App, 0, len(entry.Apps))
	for _, app := range entry.Apps {
		if app.ID != appID {
			kept = append(kept, app)
		}
	}
	entry.Apps = kept
	effective[component] = entry
}

func appendClaimProblems(conflicts map[string][]ClassProblem, byComponent map[string][]string) {
	for component, items := range byComponent {
		sort.Strings(items)
		conflicts[component] = append(conflicts[component], ClassProblem{Class: ClassApps, Items: items})
	}
}
