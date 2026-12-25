// Package desktop_entry_list_read verifies KOSD-C-18 with DASH-C-84: a console
// session reads the desktop entry collection through its declared class read
// scope, and the per-object rule narrows the returned page to the session's own
// entries.
package desktop_entry_list_read

import (
	"context"
	"net/http"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/write"
	"github.com/tsic404/kosd/tests/integration/harness"
)

const (
	group   = "desktop.kos.tsic.top"
	version = "v1"
	kind    = "DesktopEntry"
	plural  = "desktopentries"

	listPath = "/api/v1/resources/DesktopEntry?apiVersion=" + group + "/" + version + "&namespace=" + harness.Namespace
)

// declaration carries the desktop entry class and the read scope the product
// declares: every signed-in role reads the class, the Owner role writes it, and
// DASH-C-84 narrows a page to its own entries.
func declaration() extension.Declaration {
	return extension.Declaration{
		Identifier: "kos-dashboard",
		Version:    "1.0.0",
		APIGroup:   group,
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: group, Kind: kind, Resource: plural,
				Versions: []string{version}, Namespaced: true,
			}},
		},
		Permissions: []extension.Permission{
			{
				Contribution:  kind,
				ObjectWriters: []write.Role{write.RoleOwner},
			},
			{
				Contribution: "entry-controller",
				ReadScope: extension.ReadScope{
					Kinds: []extension.GroupKind{
						{Group: api.Group, Kind: "Application"},
						{Group: group, Kind: kind},
					},
				},
			},
		},
	}
}

// entry builds one stored desktop entry owned by owner.
func entry(name, owner string) map[string]any {
	return map[string]any{
		"apiVersion": group + "/" + version,
		"kind":       kind,
		"metadata":   map[string]any{"name": name, "namespace": harness.Namespace},
		"spec":       map[string]any{"owner": owner, "title": name},
	}
}

// requireListedNames asserts the page returns exactly the names in want.
func requireListedNames(t *testing.T, body map[string]any, want ...string) {
	t.Helper()
	items := harness.Items(t, body)
	if len(items) != len(want) {
		t.Fatalf("listed %d entries, want %v: %v", len(items), want, items)
	}
	for index, item := range items {
		ref, _ := item["ref"].(map[string]any)
		if name, _ := ref["name"].(string); name != want[index] {
			t.Fatalf("entry %d = %q, want %q", index, name, want[index])
		}
	}
}

// TestDesktopEntryListRead__returnsTheSessionsOwnEntries covers KOSD-C-18 with
// DASH-C-84 and KOSD-C-139 on a real cluster: the class read scope admits the
// collection read (200 and an empty page when there are no entries), and the
// per-item ownership evidence narrows the page to the verified own entries.
func TestDesktopEntryListRead__returnsTheSessionsOwnEntries(t *testing.T) {
	cluster := harness.Start(t)
	cluster.InstallCRD(t, group, version, kind, plural, true)
	installation := cluster.InstallPackage(t, "kos-dashboard", declaration(), extension.MemoryArtifacts{})
	registry := installation.Registry()
	system := cluster.StartAccess(t, registry, func(config *controlplane.Config) {
		config.Extensions = registry
	})
	owner := system.Owner(t, "owner", "owner-password")
	member := system.Account(t, owner, "member", "member-password", write.RoleMember)

	// Zero entries: the list is an empty page, not not_found.
	status, body := system.Call(t, owner, http.MethodGet, listPath, nil, nil)
	if status != http.StatusOK {
		t.Fatalf("empty list status = %d %v, want 200", status, body)
	}
	requireListedNames(t, body)

	// One formal entry created through the console write path carries its
	// confirmed ownership evidence (KOSD-C-139).
	createRequest := entry("verified-entry", "owner")
	status, body = system.Call(t, owner, http.MethodPost, listPath+"&createMode=direct", createRequest, nil)
	if status != http.StatusAccepted {
		t.Fatalf("create verified-entry status = %d %v, want 202", status, body)
	}

	// Directly written entries carry no ownership evidence, and evidence for
	// the same username under another account ID does not verify ownership.
	entries := cluster.ExtensionResource(group, version, plural, harness.Namespace)
	ctx := context.Background()
	createDirect := func(name, entryOwner string) *unstructured.Unstructured {
		t.Helper()
		created, err := entries.Create(ctx, &unstructured.Unstructured{Object: entry(name, entryOwner)}, metav1.CreateOptions{})
		if err != nil {
			t.Fatalf("create desktop entry %s: %v", name, err)
		}
		return created
	}
	createDirect("unverified-entry", "owner")
	system.Account(t, owner, "other-owner", "other-password", write.RoleOwner)
	otherUser, err := system.Identity.Store.UserByName(ctx, "other-owner")
	if err != nil {
		t.Fatalf("read other-owner account: %v", err)
	}
	trail := identity.AuditTrail{Store: system.Identity.Store}
	recordEvidence := func(name, actor, accountID string, object *unstructured.Unstructured) {
		t.Helper()
		if err := trail.RecordOwnership(ctx, controlplane.AuditRecord{
			Actor:           actor,
			ActorAccountID:  accountID,
			Object:          controlplane.ObjectRef{Group: group, Kind: kind, Namespace: harness.Namespace, Name: name},
			ObjectUID:       string(object.GetUID()),
			ObjectGroup:     group,
			ObjectResource:  plural,
			ObjectNamespace: harness.Namespace,
			ObjectName:      name,
		}); err != nil {
			t.Fatalf("record ownership evidence for %s: %v", name, err)
		}
	}
	recordEvidence("other-account-entry", "owner", otherUser.AccountID, createDirect("other-account-entry", "owner"))
	recordEvidence("other-entry", "other-owner", otherUser.AccountID, createDirect("other-entry", "other-owner"))

	status, body = system.Call(t, owner, http.MethodGet, listPath, nil, nil)
	if status != http.StatusOK {
		t.Fatalf("owner list status = %d %v, want 200", status, body)
	}
	requireListedNames(t, body, "verified-entry")

	status, body = system.Call(t, member, http.MethodGet, listPath, nil, nil)
	if status != http.StatusOK {
		t.Fatalf("member list status = %d %v, want 200", status, body)
	}
	requireListedNames(t, body)
}
