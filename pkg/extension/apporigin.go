package extension

import (
	"context"
	"errors"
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
// component's other classes stay active. The applications of a component in
// previous already hold their origins in the authoritative registry, so a
// candidate of another component cannot take an origin a served version still
// holds before the registry judges either of them (KOSD-C-130). The ownership
// comes from the served inventory, not only from versions already rolled back
// this round, so an earlier competitor cannot claim it while the component's
// candidate is still being judged.
func applyAppOrigins(active []activated, effective map[string]Contributions, conflicts map[string][]ClassProblem, consoleOrigin string, enforce bool, previous map[string]Registered) (map[string]map[string]string, map[string]map[string]string, map[string]map[string]string, map[string]bool) {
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
		key     string
		display string
	}
	claimed := map[string]claim{}
	for _, component := range active {
		served, ok := previous[component.name]
		if !ok || !served.ServedFacts() || served.Identifier == "" {
			continue
		}
		for _, app := range served.Loaded().Contributions.Apps {
			resolved, problems := resolveAppOrigins(app)
			if len(problems) > 0 {
				continue
			}
			owner := claim{
				key:     component.uid + "|" + app.ID,
				display: served.Identifier + "/" + app.ID,
			}
			for _, origin := range []string{claimOrigin(resolved.entryOrigin), claimOrigin(resolved.backendOrigin)} {
				if origin == "" {
					continue
				}
				if _, taken := claimed[origin]; !taken {
					claimed[origin] = owner
				}
			}
		}
	}
	for _, component := range active {
		entry := effective[component.name]
		if len(entry.Apps) == 0 {
			continue
		}
		kept := make([]App, 0, len(entry.Apps))
		for _, app := range entry.Apps {
			resolved, problems := resolveAppOrigins(app)
			owner := claim{
				key:     component.uid + "|" + app.ID,
				display: component.loaded.Identifier + "/" + app.ID,
			}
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
				{"entry", claimOrigin(resolved.entryOrigin)},
				{"backend.health", claimOrigin(resolved.backendOrigin)},
			}
			for _, candidate := range fields {
				if candidate.origin == "" {
					continue
				}
				if existing, taken := claimed[candidate.origin]; taken && existing.key != owner.key {
					problems = append(problems, candidate.name+" origin "+candidate.origin+" is already used by "+existing.display)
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
					claimed[candidate.origin] = owner
				}
			}
			kept = append(kept, app)
			if origins[component.loaded.Identifier] == nil {
				origins[component.loaded.Identifier] = map[string]string{}
			}
			origins[component.loaded.Identifier][app.ID] = claimOrigin(resolved.entryOrigin)
			if instances[component.loaded.Identifier] == nil {
				instances[component.loaded.Identifier] = map[string]string{}
			}
			instances[component.loaded.Identifier][app.ID] = component.uid
			if backend := claimOrigin(resolved.backendOrigin); backend != "" {
				if backends[component.loaded.Identifier] == nil {
					backends[component.loaded.Identifier] = map[string]string{}
				}
				backends[component.loaded.Identifier][app.ID] = backend
			}
		}
		entry.Apps = kept
		effective[component.name] = entry
	}
	return origins, backends, instances, rejected
}

// claimOrigin normalises one resolved origin with the registry's canonical
// rule, so local admission and the authoritative snapshot agree on what one
// origin is (KOSD-C-130).
func claimOrigin(raw string) string {
	if raw == "" {
		return ""
	}
	if canonical, err := windowrouting.CanonicalOrigin(raw); err == nil {
		return canonical
	}
	return raw
}

// claimAppRef names one application a claim request belongs to.
type claimAppRef struct {
	component string
	uid       string
	appID     string
}

// reconcileAppClaims commits the candidate origins to the authoritative
// registry (KOSD-C-130). Only applications the registry accepts remain in
// effect; a conflict or an unreadable registry is a ClassApps problem naming
// the field and the owning application. A component in atomic is admitted as a
// whole: when the authoritative snapshot refuses any of its applications,
// nothing is written and withheld names it so the caller rolls the whole
// upgrade back before any claim is published.
func reconcileAppClaims(ctx context.Context, store windowrouting.ClaimStore, active []activated, effective map[string]Contributions, conflicts map[string][]ClassProblem, origins, backends, instances map[string]map[string]string, rejected map[string]bool, atomic map[string]bool, hold map[string]bool) (map[string]map[string]string, map[string]map[string]string, map[string]map[string]string, map[string]bool, error) {
	refs := map[string]claimAppRef{}
	requests := make([]windowrouting.ClaimRequest, 0)
	identifiers := map[string]string{}
	for _, component := range active {
		identifier := component.loaded.Identifier
		identifiers[component.uid] = identifier
		for _, app := range effective[component.name].Apps {
			key := component.uid + "|" + app.ID
			refs[key] = claimAppRef{component: component.name, uid: component.uid, appID: app.ID}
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
	for uid := range hold {
		requests = append(requests, windowrouting.ClaimRequest{ComponentUID: uid, Hold: true})
	}
	accepted, claimConflicts, withheldUIDs, err := windowrouting.ReconcileClaimsWithAtomicComponents(ctx, store, requests, atomic)
	if err != nil {
		return origins, backends, instances, nil, err
	}
	byComponent := map[string][]string{}
	if len(withheldUIDs) > 0 {
		for key, ref := range refs {
			if accepted[key] {
				continue
			}
			byComponent[ref.component] = append(byComponent[ref.component],
				fmt.Sprintf("app %s: %s", ref.appID, strings.Join(claimConflictItems(ref, claimConflicts, identifiers), "; ")))
		}
		appendClaimProblems(conflicts, byComponent)
		withheld := map[string]bool{}
		for _, component := range active {
			if withheldUIDs[component.uid] {
				withheld[component.name] = true
			}
		}
		return origins, backends, instances, withheld, nil
	}
	for key, ref := range refs {
		if accepted[key] {
			continue
		}
		byComponent[ref.component] = append(byComponent[ref.component],
			fmt.Sprintf("app %s: %s", ref.appID, strings.Join(claimConflictItems(ref, claimConflicts, identifiers), "; ")))
		dropApp(effective, ref.component, ref.appID)
	}
	appendClaimProblems(conflicts, byComponent)
	o, b, i, _ := applyAppOrigins(active, effective, conflicts, "", false, nil)
	return o, b, i, nil, nil
}

// claimConflictItems renders the authoritative conflicts of one rejected
// application, naming the field and the owning application.
func claimConflictItems(ref claimAppRef, claimConflicts []windowrouting.ClaimConflict, identifiers map[string]string) []string {
	items := make([]string, 0)
	for _, conflict := range claimConflicts {
		if conflict.ComponentUID != ref.uid || conflict.AppID != ref.appID {
			continue
		}
		owner := conflict.Owner
		if parts := strings.SplitN(conflict.Owner, "/", 2); len(parts) == 2 {
			if identifier, known := identifiers[parts[0]]; known {
				owner = identifier + "/" + parts[1]
			}
		}
		items = append(items, fmt.Sprintf("%s origin %s is already used by %s", conflict.Field, conflict.Origin, owner))
	}
	if len(items) == 0 {
		items = append(items, "origin claim was not accepted")
	}
	sort.Strings(items)
	return items
}

// claimFailureProblems names every active application whose admission the
// registry read or commit refused this round.
func claimFailureProblems(active []activated, effective map[string]Contributions, err error) map[string][]string {
	byComponent := map[string][]string{}
	reason := claimFailureReason(err)
	for _, component := range active {
		apps := effective[component.name].Apps
		if len(apps) == 0 {
			continue
		}
		items := make([]string, 0, len(apps))
		for _, app := range apps {
			items = append(items, fmt.Sprintf("app %s: %s", app.ID, reason))
		}
		sort.Strings(items)
		byComponent[component.name] = items
	}
	return byComponent
}

// claimFailureReason states why the authoritative claim admission failed.
func claimFailureReason(err error) string {
	if errors.Is(err, windowrouting.ErrClaimsConflict) {
		return fmt.Sprintf("origin claim registry changed before the commit: %v", err)
	}
	return fmt.Sprintf("origin claim registry is unavailable: %v", err)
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

// appOriginConflicts collects the App problems applyAppOrigins recorded while
// it admitted the active set's applications.
func appOriginConflicts(conflicts map[string][]ClassProblem) map[string][]ClassProblem {
	problems := map[string][]ClassProblem{}
	for component, entries := range conflicts {
		for _, entry := range entries {
			if entry.Class != ClassApps || len(entry.Items) == 0 {
				continue
			}
			problems[component] = append(problems[component], entry)
		}
	}
	return problems
}

// mergeClassProblems appends incoming items to the matching class problem
// without repeating an item applyAppOrigins and the registry preview both
// reported.
func mergeClassProblems(existing, incoming []ClassProblem) []ClassProblem {
	for _, problem := range incoming {
		merged := false
		for index := range existing {
			if existing[index].Class != problem.Class {
				continue
			}
			seen := make(map[string]bool, len(existing[index].Items))
			for _, item := range existing[index].Items {
				seen[item] = true
			}
			for _, item := range problem.Items {
				if seen[item] {
					continue
				}
				seen[item] = true
				existing[index].Items = append(existing[index].Items, item)
			}
			merged = true
			break
		}
		if !merged {
			existing = append(existing, ClassProblem{Class: problem.Class, Items: append([]string(nil), problem.Items...)})
		}
	}
	return existing
}
