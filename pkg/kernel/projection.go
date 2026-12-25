package kernel

import (
	"sync"

	"github.com/tsic404/kosd/pkg/access"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/write"
)

// Projection is the contribution projection every surface reads. One process
// outlives any single install pass, so the projection is replaced in place
// whenever a pass finishes (KOSD-C-28).
type Projection struct {
	mu       sync.RWMutex
	registry *extension.Registry
	// onPublish runs after a pass replaces the projection, so an artifact
	// derived from the installed set (the data-plane token table) follows an
	// uninstall or reinstall (KOSD-C-86). It is set once, before the loops run.
	onPublish func()
}

// NewProjection builds an empty projection: no component is active yet.
func NewProjection() *Projection { return &Projection{} }

// Publish replaces the projection with the one a pass produced; a nil registry
// is the projection of no active component.
func (p *Projection) Publish(registry *extension.Registry) {
	p.mu.Lock()
	p.registry = registry
	onPublish := p.onPublish
	p.mu.Unlock()
	// The callback reads the projection it was told about, so it runs after the
	// swap and outside the lock.
	if onPublish != nil {
		onPublish()
	}
}

// ObservePublish installs the callback a finished pass runs after it replaces
// the projection; nil disables it.
func (p *Projection) ObservePublish(callback func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.onPublish = callback
}

// Registry is the active projection, or nil before the first install pass.
func (p *Projection) Registry() *extension.Registry {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.registry
}

// ObjectClass implements controlplane.ExtensionKinds.
func (p *Projection) ObjectClass(group, kind string) (controlplane.ExtensionObjectClass, bool) {
	return p.Registry().ObjectClass(group, kind)
}

// InstallOf implements controlplane.ExtensionInstallSource: the install
// instance a served class belongs to (KOSD-C-103).
func (p *Projection) InstallOf(group, kind string) (controlplane.ExtensionInstall, bool) {
	install, ok := p.Registry().InstallOf(group, kind)
	if !ok {
		return controlplane.ExtensionInstall{}, false
	}
	return controlplane.ExtensionInstall{
		Identifier:  install.Identifier,
		Component:   install.Component,
		UID:         install.UID,
		Declaration: install.Declaration,
	}, true
}

// Settings implements settings.Declarations.
func (p *Projection) Settings() []extension.Setting { return p.Registry().Settings() }

// IsActive implements controlplane.TerminalExtensions: a component that has
// not reached the active set serves no terminal session (KOSD-F-16).
func (p *Projection) IsActive(identifier string) bool {
	return p.Registry().IsActive(identifier)
}

// Setting implements settings.Declarations.
func (p *Projection) Setting(id string) (extension.Setting, bool) {
	return p.Registry().Setting(id)
}

// Pages implements pages.Declarations.
func (p *Projection) Pages() []extension.Page { return p.Registry().Pages() }

// PageFor implements pages.Declarations.
func (p *Projection) PageFor(id string, role write.Role) (extension.Page, bool) {
	return p.Registry().PageFor(id, role)
}

// PageContributor implements the pages ownership seam (KOSD-C-53).
func (p *Projection) PageContributor(id string, role write.Role) (string, bool) {
	return p.Registry().PageContributor(id, role)
}

// Apps implements apps.Declarations.
func (p *Projection) Apps() []extension.InstalledApp { return p.Registry().Apps() }

// CatalogueSources implements catalogue.Declarations.
func (p *Projection) CatalogueSources() []extension.CatalogueSource {
	return p.Registry().CatalogueSources()
}

// Capabilities implements catalogue.Declarations.
func (p *Projection) Capabilities() []extension.Capability {
	return p.Registry().Capabilities()
}

// PreferenceKeys implements identity.PreferenceSchemas.
func (p *Projection) PreferenceKeys(identifier string) ([]string, bool) {
	return p.Registry().PreferenceKeys(identifier)
}

// DeclaredBy implements access.ExtensionRoles.
func (p *Projection) DeclaredBy(group, kind string) (string, bool) {
	return p.Registry().DeclaredBy(group, kind)
}

// ObjectWriters implements access.ExtensionRoles.
func (p *Projection) ObjectWriters(group, kind string) ([]write.Role, bool) {
	return p.Registry().ObjectWriters(group, kind)
}

// ReadScopes implements access.ExtensionRoles: the read permissions an
// extension currently declares (KOSD-C-85).
func (p *Projection) ReadScopes(identifier string) []access.DeclaredRead {
	return p.Registry().ReadScopes(identifier)
}

// AppInstall implements access.ExtensionRoles: one installed application's
// declaration read from one projection snapshot, so the origin, the read
// permissions and the install instance cannot straddle a reinstall
// (KOSD-C-75).
func (p *Projection) AppInstall(identifier, appID string) (access.AppInstall, bool) {
	return p.Registry().AppInstall(identifier, appID)
}

// AppOrigin implements access.ExtensionRoles: the entry origin an installed
// application declares (KOSD-C-87).
func (p *Projection) AppOrigin(identifier, appID string) (string, bool) {
	return p.Registry().AppOrigin(identifier, appID)
}

// AppInstance implements identity.InstalledApps: the install instance that
// declared an installed application (KOSD-C-75).
func (p *Projection) AppInstance(identifier, appID string) (string, bool) {
	return p.Registry().AppInstance(identifier, appID)
}
