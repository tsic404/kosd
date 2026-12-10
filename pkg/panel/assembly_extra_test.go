package panel

import (
	"context"
	"testing"
	"time"

	appcenter "github.com/tsic404/kos-appstore/appcenter"
	kosconsole "github.com/tsic404/kos-console/app"
	devicemanager "github.com/tsic404/kos-devicemanager/pkg/devicemanager"
	kosdiagnostics "github.com/tsic404/kos-diagnostics"
	kosnetwork "github.com/tsic404/kos-network/pkg/network"
	notification "github.com/tsic404/kos-notification/pkg/notification"
	"github.com/tsic404/kos-sdk/manifest"
	kossettings "github.com/tsic404/kos-settings/pkg/kossettings"
	kosstorage "github.com/tsic404/kos-storage/pkg/storage"
	taskmanager "github.com/tsic404/kos-taskmanager/app"
	kosupdater "github.com/tsic404/kos-updater/pkg/updater"

	"github.com/tsic404/kosd/pkg/catalogue"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/pages"
	"github.com/tsic404/kosd/pkg/write"
)

// panelSentinelReadings marks a product reader a caller supplied, so the
// assembly test can tell it apart from the one this package would build.
type panelSentinelReadings struct {
	identifier string
}

// Read implements pages.Readings.
func (s panelSentinelReadings) Read(context.Context, identity.Session, extension.PageItem) (pages.Reading, *controlplane.Error) {
	return pages.Reading{Value: s.identifier, ObservedAt: time.Unix(0, 0)}, nil
}

// TestPanelAssembly__RegistersEveryFirstPartyReaderAndKeepsASuppliedOne pins
// KOSD-C-53's single assembly point: the panel carries a reader for every
// first-party product, adds the app-center reader only when a catalogue is
// wired, and never replaces a reader the host supplied for the same
// identifier.
// KOSD-TC-100, KOSD-TC-153.
func TestPanelAssembly__RegistersEveryFirstPartyReaderAndKeepsASuppliedOne(t *testing.T) {
	firstParty := map[string]bool{
		kosdiagnostics.Identifier: true,
		devicemanager.Identifier:  true,
		taskmanager.Identifier:    true,
		kosconsole.Identifier:     true,
		kosstorage.Identifier:     true,
		kosnetwork.Identifier:     true,
		kosupdater.Identifier:     true,
		kossettings.Identifier:    true,
		notification.Identifier:   true,
	}

	router := make(pages.Router)
	registerFirstParty(router, Config{})
	for identifier := range firstParty {
		if _, routed := router[identifier]; !routed {
			t.Errorf("product %q has no reader", identifier)
		}
	}
	if _, routed := router[appcenter.Identifier]; routed {
		t.Error("the app-center reader is routed without a catalogue")
	}
	if New(nil, Config{}) == nil {
		t.Fatal("the panel assembly returned no page shell")
	}

	supplied := make(pages.Router, len(firstParty)+1)
	for identifier := range firstParty {
		supplied[identifier] = panelSentinelReadings{identifier: identifier}
	}
	registerFirstParty(supplied, Config{Catalogue: &catalogue.Service{}})
	for identifier := range firstParty {
		reader, ok := supplied[identifier].(panelSentinelReadings)
		if !ok || reader.identifier != identifier {
			t.Errorf("reader of %q = %T, want the host's own reader", identifier, supplied[identifier])
		}
	}
	if _, ok := supplied[appcenter.Identifier].(appcenterReadings); !ok {
		t.Errorf("app-center reader = %T, want the per-read reader", supplied[appcenter.Identifier])
	}
}

// TestAppCenterReadings__JudgesTheApplicationsInstalledAtReadTime pins
// KOSD-C-73: the app-center reader is built per read, so the window
// applications it judges are read from the host at that moment, and a host
// that declares none still reads.
// KOSD-TC-122.
func TestAppCenterReadings__JudgesTheApplicationsInstalledAtReadTime(t *testing.T) {
	calls := 0
	readings := appcenterReadings{
		applications: func() []manifest.AppManifest {
			calls++
			return []manifest.AppManifest{{ID: "files"}}
		},
		now: func() time.Time { return time.Unix(0, 0) },
	}
	_, failure := readings.Read(context.Background(), identity.Session{Username: "owner", Role: write.RoleOwner},
		extension.PageItem{Reference: "unrouted/item"})
	if failure == nil {
		t.Fatal("an unresolvable app-center item was read")
	}
	if calls != 1 {
		t.Fatalf("the host's applications were read %d times, want once per read", calls)
	}

	readings.applications = nil
	if _, failure := readings.Read(context.Background(), identity.Session{},
		extension.PageItem{Reference: "unrouted/item"}); failure == nil {
		t.Fatal("an unresolvable app-center item was read without applications")
	}
	if calls != 1 {
		t.Fatalf("the nil application source was called %d times", calls)
	}
}

// TestConsoleReadings__WithATerminalSourceWiresSessionsAndAudits pins
// KOSD-C-90 and KOSD-C-96 at the host seam: a panel given the host's terminal
// surface reads that host's sessions, Pod candidates and audit events instead
// of leaving the page's items unrouted.
// KOSD-TC-182.
func TestConsoleReadings__WithATerminalSourceWiresSessionsAndAudits(t *testing.T) {
	source := terminalSourceStub{
		sessions: []controlplane.TerminalSessionView{{SessionID: "session-1", State: "active"}},
		events:   []controlplane.TerminalEvent{{ID: 7, Event: "create"}},
	}
	readings := consoleReadings(Config{Terminal: source, Now: func() time.Time { return time.Unix(0, 0) }})
	if readings.Targets == nil {
		t.Fatal("a terminal source left the target reader unset")
	}
	if readings.Sessions == nil || readings.Audits == nil {
		t.Fatal("a terminal source left the session or audit reader unset")
	}
	sessions, failure := readings.Sessions.List(context.Background(), identity.Session{Username: "owner"})
	if failure != nil || len(sessions) != 1 || sessions[0].SessionID != "session-1" {
		t.Fatalf("sessions = %+v (%+v), want the host's session", sessions, failure)
	}
	events, failure := readings.Audits.Events(context.Background(), identity.Session{Username: "owner"}, "session-1")
	if failure != nil || len(events) != 1 || events[0].EventID != 7 || events[0].Event != "create" {
		t.Fatalf("events = %+v (%+v), want the host's audit event", events, failure)
	}
	if _, ok := readings.Audits.(terminalAudits); !ok {
		t.Fatalf("audit reader = %T, want the host adapter", readings.Audits)
	}
	if _, ok := readings.Targets.(*kosconsole.ObjectTargets); !ok {
		t.Fatalf("target reader = %T, want the object target reader", readings.Targets)
	}
}
