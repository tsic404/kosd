// Package panel assembles the control plane's panel: the pages the active
// components declare and the readers that resolve their server-source items
// (KOSD-C-22, KOSD-C-53). The production process and the acceptance harness both
// build the panel here, so the two cannot wire different readers.
package panel

import (
	"context"
	"time"

	"k8s.io/client-go/dynamic"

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
	"github.com/tsic404/kosd/pkg/diagnostics"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/pages"
)

// Product is one extension product whose page items the host resolves itself.
// Identifier is the prefix the product's item references start with.
type Product struct {
	Identifier string
	Readings   pages.Readings
}

// TerminalSource is the control-plane terminal surface the panel's terminal
// page reads (KOSD-C-90, KOSD-C-95, KOSD-C-96). The host that serves the page
// owns the sessions, so it passes itself instead of going through a second
// process.
type TerminalSource interface {
	// TerminalSessions lists one account's sessions, oldest first.
	TerminalSessions(account string) []controlplane.TerminalSessionView
	// TerminalAuditEvents reads one session's audit events.
	TerminalAuditEvents(ctx context.Context, sessionID string, limit int) ([]controlplane.TerminalEvent, error)
	// ApplicationPodCandidates lists the Pods one application controls.
	ApplicationPodCandidates(ctx context.Context, namespace, name string) ([]controlplane.PodCandidate, *controlplane.Error)
}

// Config carries what the panel needs from the process that serves it.
type Config struct {
	// Dynamic reads the cluster objects the product readers project (KOSD-C-12).
	Dynamic dynamic.Interface
	// Environment is the extension state the diagnostics reader reports
	// (KOSD-C-26); an empty value leaves extension segments unobservable.
	Environment diagnostics.Environment
	// Audit reads the control-plane audit records the maintenance origin comes
	// from (KOSD-C-14, KOSD-C-82); nil leaves an unschedulable node's origin
	// unknown.
	Audit taskmanager.AuditReader
	// Now supplies the read clock; nil selects time.Now.
	Now func() time.Time
	// Banners supplies the shell-level notice; nil shows none (KOSD-C-56).
	Banners pages.Banners
	// NotificationSecrets reports whether a channel has a stored credential
	// (NOTIFY-C-5, KOSD-C-14); nil reports none set, because the host holds no
	// credential store.
	NotificationSecrets notification.SecretSource
	// Products are further product readers, keyed by product identifier. A
	// caller-supplied reader for a first-party product replaces the one this
	// package builds, so a host that serves its own build is not silently
	// replaced. A host supplies no reader merely to make a page readable.
	Products []Product

	// Catalogue serves the app-center catalogue reads (KOSD-C-24); nil leaves
	// the app-center page unrouted on a host without a catalogue.
	Catalogue *catalogue.Service
	// Applications reports the window applications active components declare
	// (KOSD-C-73). It is read on every page read, so an install that lands
	// after the process started still shows its application's capabilities;
	// nil renders an empty capability set.
	Applications func() []manifest.AppManifest
	// Artifacts reads the package an installed component names (KOSD-C-7).
	Artifacts extension.ArtifactSource
	// Preflights reads the control-plane upgrade preflight records
	// (KOSD-C-88); nil leaves the item stating no record source is wired.
	Preflights kosupdater.Preflights
	// Settings projects the setting items the settings product contributes
	// (KOSD-C-23); nil leaves those items stating why they cannot read.
	Settings kossettings.SettingReader
	// Members reads the accounts the user page shows (SETTINGS-C-1); nil
	// leaves the item stating why it cannot list them.
	Members kossettings.MemberSource
	// NodeUsage and VolumeUsage report sampled consumption (KOSD-C-36,
	// KOSD-C-71); nil states that no metric source is configured.
	NodeUsage   kossettings.UsageSource
	VolumeUsage kosstorage.UsageSource
	// Resolver answers the network page's read-time probe (NET-C-1); nil uses
	// the process resolver.
	Resolver kosnetwork.Resolver
	// Terminal is the control-plane terminal surface the terminal page reads
	// (KOSD-C-90); nil leaves the page's session and Pod items unrouted.
	Terminal TerminalSource
}

// WindowApplications converts the installed window applications to the shape
// the app-center reader carries into its entries (KOSD-C-73, APPSTORE-C-77):
// the reader renders the declared permission set, and the rest of the
// declaration belongs to the launcher rather than the page.
func WindowApplications(apps []extension.InstalledApp) []manifest.AppManifest {
	converted := make([]manifest.AppManifest, 0, len(apps))
	for _, installed := range apps {
		permissions := make([]manifest.Permission, 0, len(installed.Manifest.Permissions))
		for _, permission := range installed.Manifest.Permissions {
			permissions = append(permissions, manifest.Permission(permission))
		}
		converted = append(converted, manifest.AppManifest{
			ID:          installed.Manifest.ID,
			Permissions: permissions,
		})
	}
	return converted
}

// New builds the page shell with every first-party product reader registered in
// one table.
//
// The first-party product readers are registered here rather than by a caller:
// the readers ship with the control plane, so they stay in the table while the
// pages themselves appear and disappear with the declarations that declare them
// (KOSD-C-28, KOSD-C-29). The page declarations stay with the products; only
// the read side is hosted here (KOSD-C-53).
func New(declarations pages.Declarations, config Config) *pages.Service {
	router := make(pages.Router, len(config.Products)+10)
	for _, product := range config.Products {
		router[product.Identifier] = product.Readings
	}
	registerFirstParty(router, config)
	return pages.New(declarations, pages.Config{
		Readings: router,
		Now:      config.Now,
		Banners:  config.Banners,
	})
}

// registerFirstParty adds every product reader this build carries. A reader the
// caller supplied for the same identifier wins.
func registerFirstParty(router pages.Router, config Config) {
	// The product whose reader the control plane itself hosts from the start.
	if _, supplied := router[kosdiagnostics.Identifier]; !supplied {
		router[kosdiagnostics.Identifier] = kosdiagnostics.NewReader(config.Dynamic, config.Environment, config.Now)
	}
	if _, supplied := router[devicemanager.Identifier]; !supplied {
		router[devicemanager.Identifier] = &devicemanager.Readings{Dynamic: config.Dynamic, Now: config.Now}
	}
	if _, supplied := router[taskmanager.Identifier]; !supplied {
		router[taskmanager.Identifier] = &taskmanager.Readings{Dynamic: config.Dynamic, Audit: config.Audit, Now: config.Now}
	}
	if _, supplied := router[appcenter.Identifier]; !supplied && config.Catalogue != nil {
		router[appcenter.Identifier] = appcenterReadings{
			catalogue:    config.Catalogue,
			dynamic:      config.Dynamic,
			applications: config.Applications,
			now:          config.Now,
		}
	}
	if _, supplied := router[kosconsole.Identifier]; !supplied {
		router[kosconsole.Identifier] = consoleReadings(config)
	}
	if _, supplied := router[kosstorage.Identifier]; !supplied {
		router[kosstorage.Identifier] = &kosstorage.Readings{Dynamic: config.Dynamic, Usage: config.VolumeUsage, Now: config.Now}
	}
	if _, supplied := router[kosnetwork.Identifier]; !supplied {
		router[kosnetwork.Identifier] = &kosnetwork.Readings{Dynamic: config.Dynamic, Resolver: config.Resolver, Now: config.Now}
	}
	if _, supplied := router[kosupdater.Identifier]; !supplied {
		router[kosupdater.Identifier] = &kosupdater.Readings{
			Dynamic:    config.Dynamic,
			Artifacts:  config.Artifacts,
			Preflights: config.Preflights,
			Now:        config.Now,
		}
	}
	if _, supplied := router[kossettings.Identifier]; !supplied {
		router[kossettings.Identifier] = &kossettings.Readings{
			Dynamic:  config.Dynamic,
			Settings: config.Settings,
			Audit:    config.Audit,
			Usage:    config.NodeUsage,
			Members:  config.Members,
			Now:      config.Now,
		}
	}
	if _, supplied := router[notification.Identifier]; !supplied {
		router[notification.Identifier] = newNotificationReadings(config.Dynamic, config.NotificationSecrets, config.Now)
	}
}

// appcenterReadings builds the app-center reader for each read, so the window
// applications it judges are the ones installed at that moment rather than the
// set present when the process started (KOSD-C-73, APPSTORE-C-77).
type appcenterReadings struct {
	catalogue    *catalogue.Service
	dynamic      dynamic.Interface
	applications func() []manifest.AppManifest
	now          func() time.Time
}

// Read implements pages.Readings.
func (r appcenterReadings) Read(ctx context.Context, session identity.Session, item extension.PageItem) (pages.Reading, *controlplane.Error) {
	var applications []manifest.AppManifest
	if r.applications != nil {
		applications = r.applications()
	}
	readings := appcenter.NewReadings(r.catalogue, r.dynamic, applications, r.now)
	return readings.Read(ctx, session, item)
}

// consoleReadings wires the terminal page to the process that owns the
// sessions: the object source judges the targets and the TerminalSource serves
// the session and audit items (KOSD-C-90, KOSD-C-95).
func consoleReadings(config Config) *kosconsole.Readings {
	readings := &kosconsole.Readings{Now: config.Now}
	if config.Terminal == nil {
		return readings
	}
	readings.Targets = &kosconsole.ObjectTargets{
		Source: controlplane.NewClusterSource(config.Dynamic),
		Pods:   podCandidates{source: config.Terminal},
		Now:    config.Now,
	}
	readings.Sessions = terminalSessions{source: config.Terminal}
	readings.Audits = terminalAudits{source: config.Terminal}
	return readings
}

// podCandidates adapts the host's Pod projection to the page's read seam
// (KOSD-C-76).
type podCandidates struct {
	source TerminalSource
}

// Pods implements kosconsole.PodProjector.
func (p podCandidates) Pods(ctx context.Context, namespace, name string) ([]kosconsole.PodCandidate, *controlplane.Error) {
	observed, failure := p.source.ApplicationPodCandidates(ctx, namespace, name)
	if failure != nil {
		return nil, failure
	}
	candidates := make([]kosconsole.PodCandidate, 0, len(observed))
	for _, pod := range observed {
		candidates = append(candidates, kosconsole.PodCandidate{
			Namespace:  pod.Namespace,
			Name:       pod.Name,
			UID:        pod.UID,
			Containers: pod.Containers,
			ObservedAt: pod.ObservedAt,
		})
	}
	return candidates, nil
}

// terminalSessions adapts the host's session list to the page's read seam
// (KOSD-C-90).
type terminalSessions struct {
	source TerminalSource
}

// List implements kosconsole.Sessions.
func (t terminalSessions) List(_ context.Context, session identity.Session) ([]kosconsole.SessionView, *controlplane.Error) {
	views := t.source.TerminalSessions(session.Username)
	sessions := make([]kosconsole.SessionView, 0, len(views))
	for _, view := range views {
		sessions = append(sessions, kosconsole.SessionView{
			SessionID:          view.SessionID,
			TargetType:         view.TargetType,
			TargetID:           view.TargetID,
			TargetUID:          view.TargetUID,
			Namespace:          view.Namespace,
			Container:          view.Container,
			ExecutionIdentity:  view.ExecutionIdentity,
			State:              view.State,
			Reason:             view.Reason,
			ExpiresAt:          view.ExpiresAt,
			IdleTimeoutMinutes: view.IdleTimeoutMinutes,
			Limits:             kosconsole.Limits{Account: view.Limits.Account, Target: view.Limits.Target},
			Usage:              kosconsole.Usage{Account: view.Usage.Account, Target: view.Usage.Target},
		})
	}
	return sessions, nil
}

// terminalAudits adapts the host's audit trail to the page's read seam
// (KOSD-C-96).
type terminalAudits struct {
	source TerminalSource
}

// Events implements kosconsole.Audits.
func (t terminalAudits) Events(ctx context.Context, _ identity.Session, sessionID string) ([]kosconsole.AuditEvent, *controlplane.Error) {
	events, err := t.source.TerminalAuditEvents(ctx, sessionID, 0)
	if err != nil {
		return nil, &controlplane.Error{
			Code:        controlplane.CodeTerminalAuditUnavailable,
			Message:     "终端审计不可用",
			Stage:       controlplane.StageRead,
			Retryable:   true,
			SideEffects: controlplane.SideEffectsNone,
		}
	}
	rows := make([]kosconsole.AuditEvent, 0, len(events))
	for _, event := range events {
		rows = append(rows, kosconsole.AuditEvent{
			EventID:           event.ID,
			Actor:             event.Actor,
			Extension:         event.Extension,
			SessionID:         event.SessionID,
			TargetType:        event.TargetType,
			TargetID:          event.TargetID,
			TargetUID:         event.TargetUID,
			Namespace:         event.Namespace,
			Container:         event.Container,
			ExecutionIdentity: event.ExecutionIdentity,
			Event:             event.Event,
			Result:            event.Result,
			Receipt:           event.Receipt,
			Sequence:          event.Sequence,
			OccurredAt:        event.OccurredAt,
		})
	}
	return rows, nil
}
