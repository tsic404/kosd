package kernel

import (
	"context"
	"errors"
	"sort"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/approval"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/legacyremoval"
	"github.com/tsic404/kosd/pkg/write"
)

var (
	desktopEntryResource = schema.GroupVersionResource{
		Group: legacyremoval.DesktopEntryGroup, Version: "v1", Resource: legacyremoval.DesktopEntryResource,
	}
	applicationResource = schema.GroupVersionResource{
		Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "applications",
	}
)

// legacyCatalog joins the current install projection, the authoritative
// cluster objects and the account audit trail for the trusted entry
// (KOSD-C-128, KOSD-C-139).
type legacyCatalog struct {
	store      *identity.Store
	projection *Projection
	dynamic    dynamic.Interface
	authorizer controlplane.Authorizer
	runtime    *RuntimeManager
}

func newLegacyCatalog(store *identity.Store, projection *Projection, dynamic dynamic.Interface,
	authorizer controlplane.Authorizer, runtime *RuntimeManager) *legacyCatalog {
	return &legacyCatalog{
		store: store, projection: projection, dynamic: dynamic,
		authorizer: authorizer, runtime: runtime,
	}
}

// Installation resolves the current desktop extension install and its
// approved delete and declared readable namespaces (KOSD-C-128).
func (c *legacyCatalog) Installation(ctx context.Context) (legacyremoval.Installation, error) {
	if c == nil || c.projection == nil || c.dynamic == nil {
		return legacyremoval.Installation{}, errors.New("legacyremoval: installation source unavailable")
	}
	registry := c.projection.Registry()
	install, ok := registry.InstallOf(legacyremoval.DesktopEntryGroup, legacyremoval.DesktopEntryKind)
	if !ok || install.UID == "" || install.Declaration == "" || install.Identifier == "" {
		return legacyremoval.Installation{}, errors.New("legacyremoval: desktop entry class is not installed")
	}
	approved, err := c.approvedDeleteNamespaces(registry, install)
	if err != nil {
		return legacyremoval.Installation{}, err
	}
	return legacyremoval.Installation{
		UID:                      install.UID,
		Declaration:              install.Declaration,
		Extension:                install.Identifier,
		ApprovedDeleteNamespaces: approved,
		ReadableNamespaces:       readableNamespaces(registry, install.Identifier, approved),
	}, nil
}

func desktopControllers(registry *extension.Registry) map[string]bool {
	ids := map[string]bool{}
	if registry == nil {
		return ids
	}
	for _, controller := range registry.Controllers() {
		for _, managed := range controller.Manages {
			if managed.Group == legacyremoval.DesktopEntryGroup && managed.Kind == legacyremoval.DesktopEntryKind {
				ids[controller.ID] = true
			}
		}
	}
	return ids
}

// approvedDeleteNamespaces reads the installation approval ledger for active
// DesktopEntry delete approvals bound to the current controller enablement
// (ADR-059, KOSD-C-125, KOSD-C-128).
func (c *legacyCatalog) approvedDeleteNamespaces(registry *extension.Registry, install extension.ClassInstall) ([]string, error) {
	if c.runtime == nil {
		return nil, nil
	}
	controllers := desktopControllers(registry)
	if len(controllers) == 0 {
		return nil, nil
	}
	c.runtime.mu.Lock()
	defer c.runtime.mu.Unlock()
	if c.runtime.registrationErr != nil {
		return nil, c.runtime.registrationErr
	}
	if c.runtime.ledgerErr != nil {
		return nil, c.runtime.ledgerErr
	}
	if c.runtime.ledger == nil {
		return nil, nil
	}
	registration, found := c.desktopRegistrationLocked(install, controllers)
	if !found || !registration.PermissionsVerified {
		return nil, nil
	}
	namespaces := make([]string, 0)
	for _, entry := range c.runtime.ledger.Entries {
		if !controllers[entry.Controller] || entry.Group != legacyremoval.DesktopEntryGroup ||
			entry.Resource != legacyremoval.DesktopEntryResource {
			continue
		}
		if entry.Component != "" && entry.Component != install.Component {
			continue
		}
		if entry.PackageDigest != "" && entry.PackageDigest != install.Declaration {
			continue
		}
		if c.runtime.ledger.States[entry.CanonicalKey()] != approval.StateActive {
			continue
		}
		if !bindingEnabledFor(c.runtime.ledger, entry, entry.Controller, registration.ServiceAccount, install.UID) {
			continue
		}
		if entry.Namespace != "" {
			namespaces = append(namespaces, entry.Namespace)
		}
	}
	return sortedUniqueStrings(namespaces), nil
}

// desktopRegistrationLocked finds the one current registration of the desktop
// controller that serves the install instance. The caller holds runtime.mu.
func (c *legacyCatalog) desktopRegistrationLocked(install extension.ClassInstall, controllers map[string]bool) (ControllerRegistration, bool) {
	if c.runtime == nil {
		return ControllerRegistration{}, false
	}
	var matched []ControllerRegistration
	for _, registration := range c.runtime.registrations {
		if registration.Identifier != install.Identifier || !controllers[registration.Controller] {
			continue
		}
		if registration.Install != "" && registration.Install != c.installIdentity() {
			continue
		}
		if registration.ComponentUID != "" && registration.ComponentUID != install.UID {
			continue
		}
		if registration.PackageDigest != "" && registration.PackageDigest != install.Declaration {
			continue
		}
		matched = append(matched, registration)
	}
	if len(matched) != 1 {
		return ControllerRegistration{}, false
	}
	return matched[0], true
}

// installIdentity names the install instance the installation writes into its
// run registration and approval bindings. The install command and the resident
// loop both use the installation namespace (KOSD-C-115, KOSD-C-116).
func (c *legacyCatalog) installIdentity() string {
	if c.runtime != nil && c.runtime.namespace != "" {
		return c.runtime.namespace
	}
	return api.SystemNamespace
}

// readableNamespaces derives the namespaces the current declaration declares
// readable for DesktopEntry (KOSD-C-128).
func readableNamespaces(registry *extension.Registry, identifier string, approved []string) []string {
	scopes := registry.ReadScopes(identifier)
	readable := map[string]bool{}
	for _, scope := range scopes {
		covers := false
		for _, grant := range scope.Grants {
			if grant.Group == legacyremoval.DesktopEntryGroup &&
				(grant.Kind == "" || grant.Kind == legacyremoval.DesktopEntryKind) {
				covers = true
				break
			}
		}
		if !covers {
			continue
		}
		if len(scope.Namespaces) == 0 {
			for _, namespace := range approved {
				readable[namespace] = true
			}
			continue
		}
		for _, namespace := range scope.Namespaces {
			if namespace != "" {
				readable[namespace] = true
			}
		}
	}
	result := make([]string, 0, len(readable))
	for namespace := range readable {
		result = append(result, namespace)
	}
	sort.Strings(result)
	return result
}

// ListDesktopEntries reads every account's stored DesktopEntry in the named
// namespaces to the last page (KOSD-C-128).
func (c *legacyCatalog) ListDesktopEntries(ctx context.Context, namespaces []string) ([]legacyremoval.DesktopEntry, error) {
	if c == nil || c.dynamic == nil {
		return nil, errors.New("legacyremoval: object source unavailable")
	}
	entries := make([]legacyremoval.DesktopEntry, 0)
	for _, namespace := range namespaces {
		list, err := listAll(ctx, c.dynamic.Resource(desktopEntryResource).Namespace(namespace))
		if err != nil {
			return nil, err
		}
		for index := range list {
			entries = append(entries, desktopEntryOf(&list[index]))
		}
	}
	sort.SliceStable(entries, func(i, j int) bool {
		if entries[i].Namespace != entries[j].Namespace {
			return entries[i].Namespace < entries[j].Namespace
		}
		return entries[i].UID < entries[j].UID
	})
	return entries, nil
}

func listAll(ctx context.Context, resource dynamic.ResourceInterface) ([]unstructured.Unstructured, error) {
	items := make([]unstructured.Unstructured, 0)
	options := metav1.ListOptions{Limit: 500}
	for {
		page, err := resource.List(ctx, options)
		if err != nil {
			return nil, err
		}
		items = append(items, page.Items...)
		if page.GetContinue() == "" {
			return items, nil
		}
		options.Continue = page.GetContinue()
	}
}

func desktopEntryOf(object *unstructured.Unstructured) legacyremoval.DesktopEntry {
	entry := legacyremoval.DesktopEntry{
		Namespace:       object.GetNamespace(),
		Name:            object.GetName(),
		UID:             string(object.GetUID()),
		ResourceVersion: object.GetResourceVersion(),
		Labels:          copyStringMap(object.GetLabels()),
		Annotations:     copyStringMap(object.GetAnnotations()),
		Exists:          true,
	}
	spec, _ := object.Object["spec"].(map[string]any)
	entry.Spec = spec
	if owner, ok := spec["owner"].(string); ok {
		entry.Owner = owner
	}
	if application, ok := spec["application"].(map[string]any); ok {
		entry.SpecApplication = application
	}
	if reference, ok := spec["applicationRef"].(map[string]any); ok {
		entry.ApplicationRef = &legacyremoval.ApplicationRef{
			Group:           nullableStringValue(reference, "group"),
			Kind:            nullableStringValue(reference, "kind"),
			Namespace:       nullableStringValue(reference, "namespace"),
			Name:            nullableStringValue(reference, "name"),
			UID:             nullableStringValue(reference, "uid"),
			ResourceVersion: nullableStringValue(reference, "resourceVersion"),
		}
	}
	status, _ := object.Object["status"].(map[string]any)
	entry.Status = status
	if state, ok := status["cleanupState"].(string); ok {
		entry.CleanupState = state
	}
	return entry
}

func nullableStringValue(object map[string]any, key string) *string {
	value, ok := object[key]
	if !ok {
		return nil
	}
	text, ok := value.(string)
	if !ok {
		return nil
	}
	return &text
}

func copyStringMap(source map[string]string) map[string]string {
	if len(source) == 0 {
		return map[string]string{}
	}
	copied := make(map[string]string, len(source))
	for key, value := range source {
		copied[key] = value
	}
	return copied
}

// ReadDesktopEntry reads one authoritative DesktopEntry by namespace and name.
func (c *legacyCatalog) ReadDesktopEntry(ctx context.Context, namespace, name string) (legacyremoval.DesktopEntry, bool, error) {
	if c == nil || c.dynamic == nil {
		return legacyremoval.DesktopEntry{}, false, errors.New("legacyremoval: object source unavailable")
	}
	object, err := c.dynamic.Resource(desktopEntryResource).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return legacyremoval.DesktopEntry{}, false, nil
	}
	if err != nil {
		return legacyremoval.DesktopEntry{}, false, err
	}
	return desktopEntryOf(object), true, nil
}

// FindApplication resolves one visible Application by UID across namespaces
// (KOSD-C-133).
func (c *legacyCatalog) FindApplication(ctx context.Context, session legacyremoval.SessionIdentity, uid string) (legacyremoval.Application, bool, error) {
	if c == nil || c.dynamic == nil || uid == "" {
		return legacyremoval.Application{}, false, nil
	}
	items, err := listAll(ctx, c.dynamic.Resource(applicationResource).Namespace(metav1.NamespaceAll))
	if err != nil {
		return legacyremoval.Application{}, false, err
	}
	for index := range items {
		object := &items[index]
		if string(object.GetUID()) != uid {
			continue
		}
		reference := controlplane.ObjectRef{
			Group: api.Group, Kind: "Application",
			Namespace: object.GetNamespace(), Name: object.GetName(),
		}
		visible, err := c.applicationVisible(ctx, session, reference, object.Object)
		if err != nil {
			return legacyremoval.Application{}, false, err
		}
		return legacyremoval.Application{
			Namespace:       object.GetNamespace(),
			Name:            object.GetName(),
			UID:             string(object.GetUID()),
			ResourceVersion: object.GetResourceVersion(),
			Visible:         visible,
		}, true, nil
	}
	return legacyremoval.Application{}, false, nil
}

func (c *legacyCatalog) applicationVisible(ctx context.Context, session legacyremoval.SessionIdentity, ref controlplane.ObjectRef, object map[string]any) (bool, error) {
	if c.authorizer == nil {
		return false, errors.New("legacyremoval: application visibility source unavailable")
	}
	sessionCtx := identity.WithSession(ctx, identity.Session{
		Username: session.Username, AccountID: session.AccountID, Role: write.Role(session.Role),
	})
	_, err := c.authorizer.Decide(sessionCtx, controlplane.Request{
		Verb: controlplane.VerbRead, Ref: ref, Object: object,
	})
	if err == nil {
		return true, nil
	}
	if errors.Is(err, controlplane.ErrUnavailable) {
		return false, err
	}
	return false, nil
}

// OwnershipEvidence maps the authoritative ownership audit records of one
// object UID (KOSD-C-139). The UID is the only association.
func (c *legacyCatalog) OwnershipEvidence(ctx context.Context, uid string) ([]legacyremoval.OwnershipEvidence, error) {
	if c == nil || c.store == nil {
		return nil, errors.New("legacyremoval: ownership source unavailable")
	}
	records, err := c.store.OwnershipEvidence(ctx, uid)
	if err != nil {
		return nil, err
	}
	evidence := make([]legacyremoval.OwnershipEvidence, 0, len(records))
	for _, record := range records {
		evidence = append(evidence, legacyremoval.OwnershipEvidence{
			Actor:          record.Actor,
			ActorAccountID: record.ActorAccountID,
			ObjectUID:      record.ObjectUID,
			Group:          record.ObjectGroup,
			Resource:       record.ObjectResource,
			Namespace:      record.ObjectNamespace,
			Name:           record.ObjectName,
			Verb:           record.Verb,
			Result:         record.Result,
		})
	}
	return evidence, nil
}

// EntryWrite judges whether the session's current role may write the served
// DesktopEntry class under the current declaration (KOSD-C-104).
func (c *legacyCatalog) EntryWrite(ctx context.Context, session legacyremoval.SessionIdentity) (bool, error) {
	if c == nil || c.projection == nil {
		return false, errors.New("legacyremoval: declaration source unavailable")
	}
	registry := c.projection.Registry()
	if !registry.IsServing(legacyremoval.DesktopEntryGroup, legacyremoval.DesktopEntryKind) {
		return false, legacyremoval.ErrAuthorityDenied
	}
	role := write.Role(session.Role)
	writers, declared := registry.ObjectWriters(legacyremoval.DesktopEntryGroup, legacyremoval.DesktopEntryKind)
	if !declared {
		return role == write.RoleOwner, nil
	}
	for _, writer := range writers {
		if writer == role {
			return true, nil
		}
	}
	return false, nil
}

// Role reads the account's current role and immutable account identity from
// the control-plane database (KOSD-C-63, KOSD-C-139).
func (c *legacyCatalog) Role(ctx context.Context, session legacyremoval.SessionIdentity) (write.Role, error) {
	if c == nil || c.store == nil {
		return "", errors.New("legacyremoval: account source unavailable")
	}
	user, err := c.store.UserByName(ctx, session.Username)
	if err != nil {
		if errors.Is(err, identity.ErrNotFound) {
			return "", legacyremoval.ErrAuthorityDenied
		}
		return "", err
	}
	if user.Disabled || session.AccountID == "" || user.AccountID != session.AccountID {
		return "", legacyremoval.ErrAuthorityDenied
	}
	return user.Role, nil
}

// runtimeInventory adapts the installation's current desktop controller
// registration and mutual-TLS client to the internal inventory query
// (KOSD-C-128).
type runtimeInventory struct {
	runtime *RuntimeManager
	catalog *legacyCatalog
}

func (c *runtimeInventory) Query(ctx context.Context, query legacyremoval.InventoryQuery) (legacyremoval.InventoryResponse, error) {
	if c == nil || c.runtime == nil || c.catalog == nil {
		return legacyremoval.InventoryResponse{}, errors.New("legacyremoval: controller registration unavailable")
	}
	install, err := c.catalog.Installation(ctx)
	if err != nil {
		return legacyremoval.InventoryResponse{}, err
	}
	if install.UID != query.InstallationUID {
		return legacyremoval.InventoryResponse{}, errors.New("legacyremoval: installation is not current")
	}
	if query.WriteFence.State != legacyremoval.FenceClosedDrained {
		return legacyremoval.InventoryResponse{}, errors.New("legacyremoval: query requires closed_drained fence")
	}
	if !containsNamespace(install.ApprovedDeleteNamespaces, query.Namespace) ||
		!containsNamespace(install.ReadableNamespaces, query.Namespace) {
		return legacyremoval.InventoryResponse{}, errors.New("legacyremoval: namespace is not approved and readable")
	}
	registry := c.catalog.projection.Registry()
	classInstall, ok := registry.InstallOf(legacyremoval.DesktopEntryGroup, legacyremoval.DesktopEntryKind)
	if !ok {
		return legacyremoval.InventoryResponse{}, errors.New("legacyremoval: desktop entry class is not installed")
	}
	controllers := desktopControllers(registry)
	c.runtime.mu.Lock()
	registration, found := c.catalog.desktopRegistrationLocked(classInstall, controllers)
	certificate := c.runtime.certificate
	c.runtime.mu.Unlock()
	if !found || certificate == nil || registration.Endpoint == "" {
		return legacyremoval.InventoryResponse{}, errors.New("legacyremoval: desktop controller registration unavailable")
	}
	client, err := c.runtime.clientFor(registration, *certificate)
	if err != nil {
		return legacyremoval.InventoryResponse{}, err
	}
	inventory := &legacyremoval.HTTPInventoryClient{BaseURL: registration.Endpoint, HTTP: client}
	return inventory.Query(ctx, query)
}

func containsNamespace(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func sortedUniqueStrings(values []string) []string {
	seen := map[string]bool{}
	result := make([]string, 0, len(values))
	for _, value := range values {
		if value == "" || seen[value] {
			continue
		}
		seen[value] = true
		result = append(result, value)
	}
	sort.Strings(result)
	return result
}

// runLegacyRemovalLoops drives the fence rounds and reconciles accepted
// removals over the process lifetime (KOSD-C-128, KOSD-C-138).
func runLegacyRemovalLoops(ctx context.Context, service *legacyremoval.Service, gate *legacyremoval.FenceGate,
	catalog *legacyCatalog, interval time.Duration) {
	if service == nil || gate == nil || catalog == nil {
		return
	}
	if interval <= 0 {
		interval = 5 * time.Second
	}
	go gate.Drive(ctx, func(ctx context.Context) ([]string, error) {
		install, err := catalog.Installation(ctx)
		if err != nil {
			return nil, err
		}
		return install.ApprovedDeleteNamespaces, nil
	}, interval)
	go func() {
		service.ReconcilePending(ctx)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				service.ReconcilePending(ctx)
			}
		}
	}()
}

var _ legacyremoval.Catalog = (*legacyCatalog)(nil)
var _ legacyremoval.InventoryClient = (*runtimeInventory)(nil)

// recoverAdmittedWrite adapts one persisted admitted ordinary write to the
// control plane's executor-backed recovery seam (KOSD-C-128).
func recoverAdmittedWrite(domain *controlplane.Server) legacyremoval.AdmittedWriteRecovery {
	return func(ctx context.Context, write legacyremoval.AdmittedWrite) (bool, error) {
		if domain == nil {
			return false, nil
		}
		return domain.RecoverAdmittedWrite(ctx, controlplaneUserWriteRecord(write))
	}
}

func controlplaneUserWriteRecord(write legacyremoval.AdmittedWrite) controlplane.UserWriteRecord {
	return controlplane.UserWriteRecord{
		ID: write.ID, InstallationUID: write.InstallationUID, Namespace: write.Namespace,
		Operation: write.Operation,
		Type: controlplane.ObjectType{
			Group: write.ObjectGroup, Version: write.ObjectVersion,
			Kind: write.ObjectKind, Resource: write.ObjectResource, Namespaced: true,
		},
		Ref: controlplane.ObjectRef{
			Group: write.ObjectGroup, Kind: write.ObjectKind,
			Namespace: write.Namespace, Name: write.ObjectName,
		},
		RecoveryPlan:               write.RecoveryPlan,
		Stage:                      write.Stage,
		WriteID:                    write.WriteID,
		StagePlan:                  write.StagePlan,
		PlaceholderUID:             write.PlaceholderUID,
		PlaceholderResourceVersion: write.PlaceholderResourceVersion,
		ResultUID:                  write.ResultUID,
		FailureCode:                write.FailureCode,
		FailureMessage:             write.FailureMessage,
		ResultID:                   write.ResultID,
		AccountID:                  write.AccountID,
		SessionHash:                write.SessionHash,
		RequestKey:                 write.RequestKey,
		CreateMode:                 write.CreateMode,
		Declaration:                write.Declaration,
		Extension:                  write.Extension,
		Executor:                   write.Executor,
		BindingKey:                 write.BindingKey,
		BatchKey:                   write.BatchKey,
		FailureResultID:            write.FailureResultID,
		ResultResourceVersion:      write.ResultResourceVersion,
		DispatchGeneration:         write.DispatchGeneration,
		FailureDispatchGeneration:  write.FailureDispatchGeneration,
		PrepareRefused:             write.PrepareRefused,
		PrepareFailureCode:         write.PrepareFailureCode,
		PrepareFailureMessage:      write.PrepareFailureMessage,
		CleanupState:               write.CleanupState,
		CleanupWriteID:             write.CleanupWriteID,
		CleanupDispatchGeneration:  write.CleanupDispatchGeneration,
		FinishedAt:                 write.FinishedAt,
	}
}

// fenceAdmission adapts the trusted entry's fence gate to the control plane's
// user-write admission seam so ordinary DesktopEntry writes share the drain
// admission order with the close fence (KOSD-C-128).
type fenceAdmission struct {
	gate *legacyremoval.FenceGate
}

// AdmitUserWrite reports the current open-fence predicate (KOSD-C-128).
func (a fenceAdmission) AdmitUserWrite(ctx context.Context, installationUID, namespace string) (bool, error) {
	return a.gate.AdmitUserWrite(ctx, installationUID, namespace)
}

// BeginUserWrite atomically admits one ordinary write and hands back the lease
// the drain waits to see completed (KOSD-C-128).
func (a fenceAdmission) BeginUserWrite(ctx context.Context, installationUID, namespace string, descriptor controlplane.UserWriteDescriptor) (controlplane.UserWriteLease, bool, error) {
	lease, admitted, err := a.gate.BeginUserWriteFor(ctx, installationUID, namespace, legacyremoval.UserWriteDescriptor{
		Operation:    descriptor.Operation,
		Group:        descriptor.Type.Group,
		Version:      descriptor.Type.Version,
		Kind:         descriptor.Type.Kind,
		Resource:     descriptor.Type.Resource,
		Name:         descriptor.Ref.Name,
		RecoveryPlan: descriptor.RecoveryPlan,
		StagePlan:    descriptor.StagePlan,
		ResultID:     descriptor.ResultID,
		AccountID:    descriptor.AccountID,
		SessionHash:  descriptor.SessionHash,
		RequestKey:   descriptor.RequestKey,
		CreateMode:   descriptor.CreateMode,
		Staged:       descriptor.Staged,
		Declaration:  descriptor.Declaration,
		Extension:    descriptor.Extension,
		Executor:     descriptor.Executor,
		BindingKey:   descriptor.BindingKey,
		BatchKey:     descriptor.BatchKey,
	})
	if err != nil {
		if errors.Is(err, legacyremoval.ErrWriteModeConflict) {
			return nil, false, controlplane.ErrUserWriteModeConflict
		}
		if errors.Is(err, legacyremoval.ErrAcceptConflict) {
			return nil, false, controlplane.ErrUserWriteAlreadyAdmitted
		}
		return nil, admitted, err
	}
	if lease == nil || !admitted {
		return nil, admitted, nil
	}
	return admittedLease{inner: lease}, true, nil
}

// BeginUserWrites admits one DesktopEntry batch atomically with every first
// plan (KOSD-C-105).
func (a fenceAdmission) BeginUserWrites(ctx context.Context, installationUID string, items []controlplane.UserWriteBatchItem) ([]controlplane.UserWriteLease, bool, error) {
	requests := make([]legacyremoval.UserWriteBatchItem, 0, len(items))
	for _, item := range items {
		requests = append(requests, legacyremoval.UserWriteBatchItem{
			Namespace: item.Namespace,
			Descriptor: legacyremoval.UserWriteDescriptor{
				Operation:    item.Descriptor.Operation,
				Group:        item.Descriptor.Type.Group,
				Version:      item.Descriptor.Type.Version,
				Kind:         item.Descriptor.Type.Kind,
				Resource:     item.Descriptor.Type.Resource,
				Name:         item.Descriptor.Ref.Name,
				RecoveryPlan: item.Descriptor.RecoveryPlan,
				StagePlan:    item.Descriptor.StagePlan,
				ResultID:     item.Descriptor.ResultID,
				AccountID:    item.Descriptor.AccountID,
				SessionHash:  item.Descriptor.SessionHash,
				RequestKey:   item.Descriptor.RequestKey,
				CreateMode:   item.Descriptor.CreateMode,
				Staged:       item.Descriptor.Staged,
				Declaration:  item.Descriptor.Declaration,
				Extension:    item.Descriptor.Extension,
				Executor:     item.Descriptor.Executor,
				BindingKey:   item.Descriptor.BindingKey,
				BatchKey:     item.Descriptor.BatchKey,
			},
		})
	}
	leases, admitted, err := a.gate.BeginUserWrites(ctx, installationUID, requests)
	if err != nil {
		if errors.Is(err, legacyremoval.ErrWriteModeConflict) {
			return nil, false, controlplane.ErrUserWriteModeConflict
		}
		if errors.Is(err, legacyremoval.ErrAcceptConflict) {
			return nil, false, controlplane.ErrUserWriteAlreadyAdmitted
		}
		return nil, admitted, err
	}
	if !admitted {
		return nil, false, nil
	}
	adapted := make([]controlplane.UserWriteLease, 0, len(leases))
	for _, lease := range leases {
		adapted = append(adapted, admittedLease{inner: lease})
	}
	return adapted, true, nil
}

func (a fenceAdmission) PendingUserWrites(ctx context.Context, installationUID, namespace string) ([]controlplane.UserWriteRecord, error) {
	writes, err := a.gate.PendingUserWrites(ctx, installationUID, namespace)
	if err != nil {
		return nil, err
	}
	records := make([]controlplane.UserWriteRecord, 0, len(writes))
	for _, write := range writes {
		records = append(records, controlplaneUserWriteRecord(write))
	}
	return records, nil
}

func (a fenceAdmission) UserWrite(ctx context.Context, id string) (controlplane.UserWriteLease, bool, error) {
	lease, found, err := a.gate.Lease(ctx, id)
	if err != nil || !found || lease == nil {
		return nil, found, err
	}
	return admittedLease{inner: lease}, true, nil
}

// UserWriteResult reads one admitted write by its opaque result reference
// (KOSD-C-105).
func (a fenceAdmission) UserWriteResult(ctx context.Context, resultID string) (controlplane.UserWriteRecord, bool, error) {
	write, found, err := a.gate.UserWriteResult(ctx, resultID)
	if err != nil || !found {
		return controlplane.UserWriteRecord{}, found, err
	}
	return controlplaneUserWriteRecord(write), true, nil
}

// UserWriteRequest reads the original admitted write of one canonical request
// binding (KOSD-C-12).
func (a fenceAdmission) UserWriteRequest(ctx context.Context, requestKey string) (controlplane.UserWriteRecord, bool, error) {
	write, found, err := a.gate.UserWriteRequest(ctx, requestKey)
	if err != nil || !found {
		return controlplane.UserWriteRecord{}, found, err
	}
	return controlplaneUserWriteRecord(write), true, nil
}

// UserWriteBinding reads the original admission by its create-mode-free
// binding (KOSD-C-13).
func (a fenceAdmission) UserWriteBinding(ctx context.Context, bindingKey string) (controlplane.UserWriteRecord, bool, error) {
	write, found, err := a.gate.UserWriteBinding(ctx, bindingKey)
	if err != nil || !found {
		return controlplane.UserWriteRecord{}, found, err
	}
	return controlplaneUserWriteRecord(write), true, nil
}

// BeginUserWriteBatch admits one whole batch with its original plan.
func (a fenceAdmission) BeginUserWriteBatch(ctx context.Context, batch controlplane.UserWriteBatchDescriptor) ([]controlplane.UserWriteLease, bool, error) {
	items := make([]legacyremoval.UserWriteBatchItem, 0, len(batch.Items))
	for _, item := range batch.Items {
		items = append(items, legacyremoval.UserWriteBatchItem{
			Namespace: item.Namespace,
			Descriptor: legacyremoval.UserWriteDescriptor{
				Operation:    item.Descriptor.Operation,
				Group:        item.Descriptor.Type.Group,
				Version:      item.Descriptor.Type.Version,
				Kind:         item.Descriptor.Type.Kind,
				Resource:     item.Descriptor.Type.Resource,
				Name:         item.Descriptor.Ref.Name,
				RecoveryPlan: item.Descriptor.RecoveryPlan,
				StagePlan:    item.Descriptor.StagePlan,
				ResultID:     item.Descriptor.ResultID,
				AccountID:    item.Descriptor.AccountID,
				SessionHash:  item.Descriptor.SessionHash,
				RequestKey:   item.Descriptor.RequestKey,
				CreateMode:   item.Descriptor.CreateMode,
				Staged:       item.Descriptor.Staged,
				Declaration:  item.Descriptor.Declaration,
				Extension:    item.Descriptor.Extension,
				Executor:     item.Descriptor.Executor,
				BindingKey:   item.Descriptor.BindingKey,
				BatchKey:     item.Descriptor.BatchKey,
			},
		})
	}
	leases, admitted, err := a.gate.BeginUserWriteBatch(ctx, legacyremoval.UserWriteBatchPlan{
		Key: batch.Key, InstallationUID: batch.InstallationUID,
		AccountID: batch.AccountID, SessionHash: batch.SessionHash,
		Plan: batch.Plan, Items: items,
	})
	if err != nil {
		if errors.Is(err, legacyremoval.ErrWriteModeConflict) {
			return nil, false, controlplane.ErrUserWriteModeConflict
		}
		if errors.Is(err, legacyremoval.ErrAcceptConflict) {
			return nil, false, controlplane.ErrUserWriteAlreadyAdmitted
		}
		return nil, admitted, err
	}
	if !admitted {
		return nil, false, nil
	}
	adapted := make([]controlplane.UserWriteLease, 0, len(leases))
	for _, lease := range leases {
		adapted = append(adapted, admittedLease{inner: lease})
	}
	return adapted, true, nil
}

// UserWriteBatch reads one persisted original batch plan.
func (a fenceAdmission) UserWriteBatch(ctx context.Context, key string) (controlplane.UserWriteBatchRecord, bool, error) {
	batch, found, err := a.gate.UserWriteBatch(ctx, key)
	if err != nil || !found {
		return controlplane.UserWriteBatchRecord{}, found, err
	}
	return controlplane.UserWriteBatchRecord{
		Key: batch.Key, InstallationUID: batch.InstallationUID,
		AccountID: batch.AccountID, SessionHash: batch.SessionHash, Plan: batch.Plan,
		State: batch.State, PublishBlocked: batch.PublishBlocked,
		FailureStatus: batch.FailureStatus, FailureCode: batch.FailureCode,
		FailureMessage: batch.FailureMessage, FailureStage: batch.FailureStage,
		FailureSideEffects:        batch.FailureSideEffects,
		FailureRetryable:          batch.FailureRetryable,
		FailureRequiresUserAction: batch.FailureRequiresUserAction,
	}, true, nil
}

// PublishUserWriteBatch commits the whole-batch acceptance after every
// required placeholder is readable (KOSD-C-104).
func (a fenceAdmission) PublishUserWriteBatch(ctx context.Context, key string) (bool, error) {
	return a.gate.PublishUserWriteBatch(ctx, key)
}

// FailUserWriteBatch persists a confirmed prepare failure and blocks
// publication on the original batch (KOSD-C-104).
func (a fenceAdmission) FailUserWriteBatch(ctx context.Context, key string, failure controlplane.UserWriteBatchFailure) (bool, error) {
	ok, err := a.gate.FailUserWriteBatch(ctx, key, legacyremoval.BatchFailure{
		Status: failure.Status, Code: failure.Code, Message: failure.Message,
		Stage: string(failure.Stage), SideEffects: string(failure.SideEffects),
		Retryable: failure.Retryable, RequiresUserAction: failure.RequiresUserAction,
	})
	if errors.Is(err, legacyremoval.ErrAcceptConflict) {
		return false, controlplane.ErrUserWriteAlreadyAdmitted
	}
	return ok, err
}

// ReleaseUserWriteBatch clears a settled failed prepare and its drain block
// (KOSD-C-104).
func (a fenceAdmission) ReleaseUserWriteBatch(ctx context.Context, key string) (bool, error) {
	return a.gate.ReleaseUserWriteBatch(ctx, key)
}

// UserWriteBatchWrites lists the writes admitted as one original batch.
func (a fenceAdmission) UserWriteBatchWrites(ctx context.Context, key string) ([]controlplane.UserWriteRecord, error) {
	writes, err := a.gate.UserWriteBatchWrites(ctx, key)
	if err != nil {
		return nil, err
	}
	records := make([]controlplane.UserWriteRecord, 0, len(writes))
	for _, write := range writes {
		records = append(records, controlplaneUserWriteRecord(write))
	}
	return records, nil
}

// admittedLease adapts the fence gate's lease to the control plane's error
// classification so only an unconfirmed side effect keeps the drain pending
// (KOSD-C-128).
type admittedLease struct {
	inner *legacyremoval.UserWriteLease
}

func (l admittedLease) ID() string      { return l.inner.ID() }
func (l admittedLease) WriteID() string { return l.inner.WriteID() }
func (l admittedLease) Current(ctx context.Context) (controlplane.UserWriteRecord, bool, error) {
	write, found, err := l.inner.Current(ctx)
	if err != nil || !found {
		return controlplane.UserWriteRecord{}, found, err
	}
	return controlplaneUserWriteRecord(write), true, nil
}
func (l admittedLease) PreparePlaceholder(ctx context.Context, plan string) (bool, error) {
	return l.inner.PreparePlaceholder(ctx, plan)
}
func (l admittedLease) ConfirmPlaceholder(ctx context.Context, writeID, uid, resourceVersion string) (bool, error) {
	return l.inner.ConfirmPlaceholder(ctx, writeID, uid, resourceVersion)
}
func (l admittedLease) PrepareFormalization(ctx context.Context, plan string) (string, bool, error) {
	return l.inner.PrepareFormalization(ctx, plan)
}
func (l admittedLease) ConfirmFormalization(ctx context.Context, writeID string) (bool, error) {
	return l.inner.ConfirmFormalization(ctx, writeID)
}
func (l admittedLease) ConfirmOwnership(ctx context.Context, fromStage string) (bool, error) {
	return l.inner.ConfirmOwnership(ctx, fromStage)
}
func (l admittedLease) PrepareDispatch(ctx context.Context, plan string) (bool, error) {
	return l.inner.PrepareDispatch(ctx, plan)
}
func (l admittedLease) ConfirmDispatch(ctx context.Context, writeID, resultUID, resultRV string) (bool, error) {
	return l.inner.ConfirmDispatch(ctx, writeID, resultUID, resultRV)
}
func (l admittedLease) PrepareFailure(ctx context.Context, stage, writeID, code, message, resultID, targetUID, targetRV string) (bool, error) {
	return l.inner.PrepareFailure(ctx, stage, writeID, code, message, resultID, targetUID, targetRV)
}
func (l admittedLease) ConfirmFailure(ctx context.Context, resultID string) (bool, error) {
	return l.inner.ConfirmFailure(ctx, resultID)
}
func (l admittedLease) Finish(ctx context.Context, stage string) (bool, error) {
	return l.inner.Finish(ctx, stage)
}
func (l admittedLease) Abandon(ctx context.Context) (bool, error) {
	return l.inner.Abandon(ctx)
}
func (l admittedLease) DispatchGeneration(ctx context.Context, writeID string) (int64, error) {
	return l.inner.DispatchGeneration(ctx, writeID)
}
func (l admittedLease) PermitDispatch(ctx context.Context, writeID string, generation int64) (bool, error) {
	return l.inner.PermitDispatch(ctx, writeID, generation)
}
func (l admittedLease) FailureDispatchGeneration(ctx context.Context, resultID string) (int64, error) {
	return l.inner.FailureDispatchGeneration(ctx, resultID)
}
func (l admittedLease) PermitFailureDispatch(ctx context.Context, resultID string, generation int64) (bool, error) {
	return l.inner.PermitFailureDispatch(ctx, resultID, generation)
}
func (l admittedLease) RecordPrepareRefusal(ctx context.Context, code, message string) (bool, error) {
	return l.inner.RecordPrepareRefusal(ctx, code, message)
}
func (l admittedLease) MarkNotSent(ctx context.Context) (bool, error) {
	return l.inner.MarkNotSent(ctx)
}
func (l admittedLease) BeginCleanup(ctx context.Context, cleanupWriteID string) (string, bool, error) {
	return l.inner.BeginCleanup(ctx, cleanupWriteID)
}
func (l admittedLease) CleanupDispatchGeneration(ctx context.Context, writeID string) (int64, error) {
	return l.inner.CleanupDispatchGeneration(ctx, writeID)
}
func (l admittedLease) PermitCleanup(ctx context.Context, writeID string, generation int64) (bool, error) {
	return l.inner.PermitCleanup(ctx, writeID, generation)
}
func (l admittedLease) ConfirmCleanup(ctx context.Context) (bool, error) {
	return l.inner.ConfirmCleanup(ctx)
}
func (l admittedLease) CompleteCleanup(ctx context.Context) (bool, error) {
	return l.inner.CompleteCleanup(ctx)
}

var _ controlplane.UserWriteAdmission = fenceAdmission{}
var _ controlplane.UserWriteDispatchPermit = admittedLease{}
var _ controlplane.UserWriteBatchCleanup = admittedLease{}
var _ controlplane.UserWriteBatchAdmission = fenceAdmission{}
var _ controlplane.UserWriteResultLookup = fenceAdmission{}
var _ controlplane.UserWriteRequestLookup = fenceAdmission{}
var _ controlplane.UserWriteBindingLookup = fenceAdmission{}
var _ controlplane.UserWriteBatchPlanAdmission = fenceAdmission{}
var _ controlplane.UserWriteBatchLookup = fenceAdmission{}
var _ controlplane.UserWriteBatchArbiter = fenceAdmission{}
