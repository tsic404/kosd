package kernel

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	authorizationv1 "k8s.io/api/authorization/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/backup"
	"github.com/tsic404/kosd/pkg/catalogue"
	"github.com/tsic404/kosd/pkg/change"
	"github.com/tsic404/kosd/pkg/databasevolume"
	"github.com/tsic404/kosd/pkg/endpoint"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/migration"
	"github.com/tsic404/kosd/pkg/provider"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/pkg/volume"
	"github.com/tsic404/kosd/pkg/windowrouting"
	"github.com/tsic404/kosd/pkg/write"
)

// loopConfig is what the kernel loops need from the process that hosts them.
type loopConfig struct {
	// Dynamic reads and writes every kernel kind.
	Dynamic dynamic.Interface
	// Namespace is the installation namespace the loops keep their own records
	// in; empty selects api.SystemNamespace.
	Namespace string
	// Resources maps a kind to the resource name discovery reported.
	Resources map[schema.GroupKind]string
	// Writer is the admitted write path every reconciler writes through.
	Writer *write.Writer
	// Projection is the contribution projection the loops read (C-28).
	Projection *Projection
	// Kube writes the admission configuration an extension declaration's
	// references require (C-97, C-98); nil leaves it untouched.
	Kube kubernetes.Interface
	// Ordering settles the pending reference writes for the uninstall gate
	// (C-101); nil leaves only stored references to block.
	Ordering *reference.Service
	// References orders a component release against the pending and stored
	// references of the component (C-101, C-102); nil settles nothing.
	References extension.ReferenceRelease
	// Webhook is the admission endpoint the install pass writes into the
	// configuration (C-99); nil writes none.
	Webhook *reference.WebhookEndpoint
	// Catalogue is the directory source sync of C-24.
	Catalogue *catalogue.Service
	// Artifacts resolves an extension package reference.
	Artifacts extension.ArtifactSource
	// Definitions reports whether the declared object classes are served by the
	// object definitions in the cluster. The install pass holds a component out
	// of the ready state until its class is served (ADR-046); nil leaves the
	// readiness gate off.
	Definitions extension.ObjectDefinitions
	// Controllers is the extension controller set; it applies each component's
	// enabled state and projects an unavailable controller's objects as
	// Unknown (C-20, C-28).
	Controllers *extension.ControllerSet
	// ControllerSource resolves the implementation this process hosts for one
	// declared extension controller (C-20). A contribution the source does not
	// resolve is declared but unavailable, so its objects project Unknown
	// instead of a stored status nobody maintains (C-08, C-20). nil means this
	// process hosts no extension controller implementation.
	ControllerSource ControllerSource
	// Readiness computes the ControllerReady condition for the controllers an
	// install pass activates (KOSD-C-110). nil leaves the condition untouched.
	Readiness extension.ControllerReadiness
	// EventReadNamespaces reports the approved namespaces a controller backend
	// may read core Events in (KOSD-C-118). nil grants none, so no Event is
	// listed or delivered.
	EventReadNamespaces func(component, controller string) []string
	// Now overrides the clock the core Event age window reads; nil uses
	// time.Now.
	Now func() time.Time
	// BackupRoot is the directory the backup worker reaches volume data under.
	BackupRoot string
	// BackupImage is the digest-pinned backup component image.
	BackupImage string
	// MigrationImage is the image that runs one migration step.
	MigrationImage string
	// Owner is the global Owner's username; an empty value leaves the restore
	// preflight without its Owner exemption (C-59, C-60).
	Owner string
	// ConsoleOrigin is the validated KOSD_CONSOLE_ORIGIN of this deployment
	// (KOSD-C-130). Empty leaves new App contributions inactive.
	ConsoleOrigin string
	// Changes receives the instance change records the application loop writes
	// (C-123); nil keeps no history.
	Changes change.Recorder
	// AssetObserver reads the splitter readiness observations the C-130 window
	// assembly needs; nil keeps the application loop without the injection.
	AssetObserver windowrouting.AssetObserver
	// ReceiptRecovery settles pending instance action receipts from the
	// authoritative terminal record (KOSD-C-123, KOSD-C-141); nil leaves
	// recovery to the request paths.
	ReceiptRecovery func(context.Context) error
	// Logger records the loops' failures.
	Logger *slog.Logger
}

// systemNamespace is the namespace the installation keeps its own records in.
func (c loopConfig) systemNamespace() string {
	if c.Namespace != "" {
		return c.Namespace
	}
	return api.SystemNamespace
}

// windowRoutingReader reads ConfigMap/kosd-window-routing from the installation
// namespace the install command renders it into (KOSD-C-130).
func (c loopConfig) windowRoutingReader() windowrouting.ClusterRoutingReader {
	return windowrouting.ClusterRoutingReader{Kube: c.Kube, Namespace: c.systemNamespace()}
}

// windowClaimStore reads ConfigMap/kosd-app-origins from the installation
// namespace the install command renders it into (KOSD-C-130).
func (c loopConfig) windowClaimStore() windowrouting.ClusterClaimStore {
	return windowrouting.ClusterClaimStore{Kube: c.Kube, Namespace: c.systemNamespace()}
}

// kernelLoops runs every kernel reconcile subject and the two periodic jobs the
// deployment owns: the install pass that refreshes the projection and the
// catalogue sync that writes application definitions (KOSD-C-03, KOSD-C-24).
type kernelLoops struct {
	config    loopConfig
	loops     []*reconcile.Controller
	observers []observer
	// application is the application reconciler, kept so the process assembly
	// can be checked without running a round (C-19).
	application *app.Controller
	// endpoint is the endpoint reconciler, kept so the process assembly can be
	// checked without running a round (KOSD-C-43, KOSD-C-130).
	endpoint *endpoint.Reconciler
	// databaseVolume drives the authorized database volume operation object
	// (KOSD-C-39, KOSD-C-146).
	databaseVolume *databasevolume.Reconciler
	// windowRouting and windowClaims are the readers the application reconciler
	// was assembled with, kept so the process assembly can be checked without a
	// round (KOSD-C-130).
	windowRouting windowrouting.ClusterRoutingReader
	windowClaims  windowrouting.ClusterClaimStore
	// hosted records the controller contributions the set holds, keyed by
	// component object name, with the signature of the set it was built from.
	// The install pass compares a fresh signature so a changed declaration
	// restarts its loops and a withdrawn component leaves the set (C-28).
	hosted map[string]string
	// rebuild recreates derived state from stored objects before the loops
	// start. The endpoint ledger is derived state, and its route cleanup must run
	// even when no endpoint remains to trigger a round (KOSD-C-44).
	rebuild func(context.Context) error
	// seen holds the object identifiers each class carried at the last
	// successful sweep, so the next sweep can deliver the ones that
	// disappeared (KOSD-C-79). Only sweepLoop reads and writes it.
	seen map[string]map[string]struct{}
	// missingReadGrants records the classes already reported as waiting for
	// the installation's read grant, so the warning is not repeated every
	// sweep (KOSD-C-79). Only sweepLoop reads and writes it.
	missingReadGrants map[string]bool
	// eventStreams are the continuous core Event watches currently feeding
	// observing controllers (KOSD-C-79). eventMu guards the map; each stream
	// guards its own snapshot and watch lifecycle.
	eventMu      sync.Mutex
	eventStreams map[string]*coreEventStream
	sweepNow     chan struct{}
}

// observer is one reconciler and the object class whose appearance or change
// triggers it. The endpoint reconciler also observes applications, because an
// endpoint's route follows its target application (KOSD-C-43, KOSD-C-78).
type observer struct {
	kind       string
	controller *reconcile.Controller
}

// newKernelLoops assembles the reconcilers over one write path. Every subject
// the C-03 and C-04 tables give a status or downstream write to is built here;
// a subject without a writer would leave its objects unobservable forever.
func newKernelLoops(config loopConfig) (*kernelLoops, error) {
	loops := &kernelLoops{
		config:   config,
		hosted:   map[string]string{},
		seen:     map[string]map[string]struct{}{},
		sweepNow: make(chan struct{}, 1),
	}

	// The provider catalogue is the capability view the application and volume
	// reconcilers compare requirements against (KOSD-C-09, KOSD-C-47). Without
	// it every application that declares a requirement would stay Pending.
	capabilities := provider.NewCatalogue(config.Writer)
	gate := referenceGateWithOrdering{
		stored: referenceGate{dynamic: config.Dynamic, projection: config.Projection},
		order:  config.Ordering,
	}
	// The component gate releases a declaration-unreadable component only after
	// this ordering settles its pending and stored references (C-101, C-102).
	// The loop's own config is the copy installLoop reads, so the gate has to be
	// written there, not only into the by-value local.
	loops.config.References = gate
	loops.windowRouting = config.windowRoutingReader()
	loops.windowClaims = config.windowClaimStore()
	application := app.NewController(
		app.NewWriterStore(config.Writer),
		app.Options{
			Capabilities: capabilities,
			Namespace:    config.systemNamespace(),
			// The uninstall asks this gate before releasing its finalizer, so a
			// served or pending reference keeps the application (C-19, C-98,
			// C-101).
			References: gate,
			Changes:    config.Changes,
			// C-130 splitter injection and AppAssetsReady observation.
			WindowRouting: loops.windowRouting,
			WindowClaims:  loops.windowClaims,
			AssetObserver: config.AssetObserver,
		},
	)
	if !application.ReferencesInstalled() {
		return nil, errors.New("application reconciler assembled without the C-19 reference gate")
	}
	loops.application = application
	if _, err := loops.register("Application", application); err != nil {
		return nil, err
	}
	if _, err := loops.register("Volume", volume.NewController(
		volume.NewWriterStore(config.Writer),
		volume.Options{
			Namespace:    config.systemNamespace(),
			Capabilities: versionSource{catalogue: capabilities},
			References:   gate,
			Release:      gate,
		},
	)); err != nil {
		return nil, err
	}
	loops.databaseVolume = databasevolume.NewReconciler(
		databasevolume.NewWriterStore(config.Writer),
		databasevolume.Options{
			Namespace: config.systemNamespace(),
			Clock:     config.Now,
			Logger:    config.Logger,
		},
	)
	// The endpoint reconciler observes its own class and the applications its
	// routes point at (KOSD-C-43, KOSD-C-45).
	endpointReconciler := endpoint.NewReconciler(config.Writer, endpointFacts{catalogue: capabilities})
	if config.Kube != nil {
		claimStore := config.windowClaimStore()
		observed := windowrouting.DynamicObservedSource{Dynamic: config.Dynamic}
		endpointReconciler.Policy = endpoint.WindowPolicy{
			Claims:   claimStore,
			Routing:  config.windowRoutingReader(),
			Classes:  observed,
			Observed: observed,
		}
		endpointReconciler.Origins = endpoint.WindowOriginBinder{Store: claimStore}
	}
	loops.endpoint = endpointReconciler
	endpoints, err := loops.register("Endpoint", endpointReconciler)
	if err != nil {
		return nil, err
	}
	if err := loops.observe("Application", endpoints); err != nil {
		return nil, err
	}
	loops.rebuild = endpointReconciler.Rebuild
	backupStore := backup.NewWriterStore(config.Writer, write.SubjectBackupReconciler)
	worker := backup.NewLocalWorker(backup.DirDataPlane{Root: config.BackupRoot})
	backupOptions := backup.Options{
		DefaultTarget: config.BackupRoot,
		WorkerImage:   config.BackupImage,
		Owner:         config.Owner,
	}
	if _, err := loops.register("BackupPolicy", backup.NewController(backupStore, worker, backupOptions)); err != nil {
		return nil, err
	}
	if _, err := loops.register("RestoreJob", backup.NewRestoreController(
		backup.NewWriterStore(config.Writer, write.SubjectMigrationReconciler),
		backup.DirDataPlane{Root: config.BackupRoot}, worker, backupOptions,
	)); err != nil {
		return nil, err
	}
	if _, err := loops.register("VolumeMigration", migration.NewController(
		migration.NewWriterStore(config.Writer),
		migration.Options{RunnerImage: config.MigrationImage},
	)); err != nil {
		return nil, err
	}
	// The validator is the Provider's only status writer (KOSD-C-03, KOSD-C-47).
	if _, err := loops.register("Provider", provider.NewReconciler(config.Writer, provider.Options{})); err != nil {
		return nil, err
	}
	return loops, nil
}

// register wraps one reconciler in its own bounded loop and records the class
// that triggers it.
func (l *kernelLoops) register(kind string, reconciler reconcile.Reconciler) (*reconcile.Controller, error) {
	controller, err := reconcile.NewController(reconciler, reconcile.Options{Workers: 1})
	if err != nil {
		return nil, err
	}
	l.loops = append(l.loops, controller)
	l.observers = append(l.observers, observer{kind: kind, controller: controller})
	return controller, nil
}

// observe adds a trigger class to an already registered controller.
func (l *kernelLoops) observe(kind string, controller *reconcile.Controller) error {
	for _, known := range l.observers {
		if known.controller == controller && known.kind == kind {
			return nil
		}
	}
	l.observers = append(l.observers, observer{kind: kind, controller: controller})
	return nil
}

// run starts every loop and the two periodic jobs, and blocks until ctx ends.
func (l *kernelLoops) run(ctx context.Context) {
	if l.rebuild != nil {
		if err := l.rebuild(ctx); err != nil {
			l.config.Logger.Error("startup rebuild failed", "error", err)
		}
	}
	var running sync.WaitGroup
	running.Add(len(l.loops))
	for _, loop := range l.loops {
		go func() {
			defer running.Done()
			loop.Run(ctx)
		}()
	}
	for _, job := range []func(context.Context){
		l.config.Controllers.Run,
		l.installLoop,
		l.sweepLoop,
		l.catalogueLoop,
		l.assetObserveLoop,
		l.receiptRecoveryLoop,
		l.databaseVolumeLoop,
	} {
		running.Add(1)
		go func() {
			defer running.Done()
			job(ctx)
		}()
	}
	running.Wait()
}

// installInstaller builds the installer from the loop's stored config, exactly
// as installLoop runs it. The stored config is what carries the reference gate
// the component release needs (C-101, C-102) and the definition source the
// readiness gate reads (ADR-046).
func (l *kernelLoops) installInstaller() *extension.Installer {
	installer := &extension.Installer{
		Dynamic:       l.config.Dynamic,
		Namespace:     l.config.systemNamespace(),
		Resources:     l.config.Resources,
		Artifacts:     l.config.Artifacts,
		Status:        l.config.Writer,
		Admission:     l.config.Kube,
		Webhook:       l.config.Webhook,
		Controllers:   l.config.Controllers,
		References:    l.config.References,
		Definitions:   l.config.Definitions,
		Readiness:     l.config.Readiness,
		Publish:       l.config.Projection.Publish,
		ConsoleOrigin: l.config.ConsoleOrigin,
		Log:           l.config.Logger,
	}
	if l.config.Kube != nil {
		installer.Claims = l.config.windowClaimStore()
	}
	return installer
}

// installLoop runs the extension install pass and publishes what it produced. A
// failed pass keeps the previous projection: an unreadable cluster is a
// transient fact, not a withdrawal (KOSD-C-56).
func (l *kernelLoops) installLoop(ctx context.Context) {
	installer := l.installInstaller()
	ticker := time.NewTicker(extensionInstallInterval)
	defer ticker.Stop()
	for {
		l.installPass(ctx, installer)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// installPass runs one install pass and publishes what it produced. The pass
// gets a deadline of its own, and the reference admission configuration it
// produces is published under a second one: the pass context is cancelled as
// soon as Install returns, so a publish that reused it would fail on every
// request with context.Canceled (C-99).
//
// A pass that completed its reads returns an installation even when some
// component write failed; those writes are retried by the next pass, so the
// components that did settle are published instead of being withheld with the
// failed one (C-28).
func (l *kernelLoops) installPass(ctx context.Context, installer *extension.Installer) {
	passCtx, cancel := context.WithTimeout(ctx, installPassTimeout)
	installation, err := installer.Install(passCtx)
	if installation != nil {
		// Publish the groups the served classes declare so the installation
		// can grant the control-plane read access (KOSD-C-04, KOSD-C-79).
		if readErr := extension.ReadGroups(passCtx, l.config.Kube, l.config.systemNamespace(), installation.ReadClasses()); readErr != nil {
			l.config.Logger.Error("control-plane extension read groups failed", "error", readErr)
		}
	}
	cancel()
	if installation == nil {
		l.config.Logger.Error("extension install pass failed", "error", err)
		return
	}
	if err != nil {
		// The failing components keep their previous state and are retried
		// next round; the rest of the pass is still served.
		l.config.Logger.Error("extension install pass incomplete", "error", err)
	}
	// The classes are projected before the configuration that names them is
	// written, so every entry the running kernel calls can be resolved by this
	// process (C-99).
	l.config.Projection.Publish(installation.Registry())
	publishCtx, publishCancel := context.WithTimeout(ctx, referencePublishTimeout)
	err = installer.PublishReferenceWebhook(publishCtx, installation.Registry())
	publishCancel()
	if err != nil {
		l.config.Logger.Error("reference admission configuration failed", "error", err)
	}
	l.syncControllers(installation.Components())
	l.syncCatalogue(ctx)
}

// ControllerSource resolves the reconcile loop this process hosts for one
// declared extension controller (C-20). ok is false for a contribution whose
// implementation this binary does not link.
type ControllerSource func(result extension.ComponentResult, contribution extension.Controller) (reconcile.Reconciler, bool)

// syncControllers brings the controller set in line with one install pass: an
// active component's declared controllers are registered with the
// implementation this process hosts, or declared when it hosts none, so their
// objects project Unknown instead of a stored status nobody maintains
// (C-08, C-20). A component that left the active set stops and leaves the set
// (C-28, C-29).
func (l *kernelLoops) syncControllers(components []extension.ComponentResult) {
	if l.config.Controllers == nil {
		return
	}
	next := map[string]string{}
	for _, result := range components {
		if !extension.IsContributing(result) {
			continue
		}
		if len(result.Contributions.Controllers) == 0 {
			continue
		}
		signature := controllerSignature(result.Contributions.Controllers)
		next[result.Name] = signature
		if l.hosted[result.Name] != signature {
			// A changed contribution set replaces the whole set: a controller
			// the declaration no longer names must not keep a serving entry.
			l.config.Controllers.Unregister(result.Name)
			for _, contribution := range result.Contributions.Controllers {
				l.startController(result, contribution)
			}
			continue
		}
		// An unchanged declaration still re-evaluates every controller: a
		// backend that was not ready at the first pass must be registered once
		// its evidence turns ready, and one that lost readiness must stop
		// serving so its objects project Unknown (KOSD-C-110). Register and
		// Declare are idempotent, so a steady pass changes nothing.
		for _, contribution := range result.Contributions.Controllers {
			l.startController(result, contribution)
		}
	}
	for component := range l.hosted {
		if _, kept := next[component]; kept {
			continue
		}
		l.config.Controllers.Unregister(component)
	}
	l.hosted = next
}

// startController registers the implementation this process hosts, or records
// the declaration as unavailable when it hosts none (C-20).
func (l *kernelLoops) startController(result extension.ComponentResult, contribution extension.Controller) {
	// A stopping or stopped component starts no new round: its implementation
	// is withdrawn while the declaration keeps the managed objects Unknown
	// until the stop is confirmed (KOSD-C-111).
	if result.Phase == extension.PhaseTerminating || result.Phase == extension.PhaseDisabled {
		if l.config.Controllers != nil {
			l.config.Controllers.Withdraw(result.Name, contribution.ID)
		}
		if err := l.config.Controllers.Declare(result.Name, contribution); err != nil {
			l.config.Logger.Error("extension controller did not declare",
				"component", result.Name, "controller", contribution.ID, "error", err)
		}
		return
	}
	if l.config.ControllerSource != nil {
		if reconciler, ok := l.config.ControllerSource(result, contribution); ok {
			if err := l.config.Controllers.Register(result.Name, contribution, reconciler); err != nil {
				l.config.Logger.Error("extension controller did not register",
					"component", result.Name, "controller", contribution.ID, "error", err)
			}
			return
		}
		// A controller that was registered and is no longer servable drops its
		// loop; the declaration below keeps its objects projecting Unknown.
		l.config.Controllers.Withdraw(result.Name, contribution.ID)
	}
	if err := l.config.Controllers.Declare(result.Name, contribution); err != nil {
		l.config.Logger.Error("extension controller did not declare",
			"component", result.Name, "controller", contribution.ID, "error", err)
	}
}

// controllerSignature names one component's controller set, so an unchanged
// declaration does not restart its loops on every pass.
func controllerSignature(contributions []extension.Controller) string {
	parts := make([]string, 0, len(contributions))
	for _, contribution := range contributions {
		classes := make([]string, 0, len(contribution.Manages))
		for _, class := range contribution.Manages {
			classes = append(classes, class.String())
		}
		sort.Strings(classes)
		observed := make([]string, 0, len(contribution.Observes))
		for _, class := range contribution.Observes {
			observed = append(observed, class.String())
		}
		sort.Strings(observed)
		runtimeImage := ""
		if contribution.Runtime != nil {
			runtimeImage = contribution.Runtime.Image
		}
		parts = append(parts, contribution.ID+"="+strings.Join(classes, ",")+"|"+strings.Join(observed, ",")+"|"+runtimeImage)
	}
	sort.Strings(parts)
	return strings.Join(parts, ";")
}

// catalogueLoop writes the definitions of installable entries even when no
// install pass changes anything (KOSD-C-24).
func (l *kernelLoops) catalogueLoop(ctx context.Context) {
	ticker := time.NewTicker(catalogueSyncInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			l.syncCatalogue(ctx)
		}
	}
}

// syncCatalogue writes the definitions the active catalogue sources offer. An
// error is transient: the next pass retries it (KOSD-C-24).
func (l *kernelLoops) syncCatalogue(ctx context.Context) {
	if l.config.Catalogue == nil {
		return
	}
	if err := l.config.Catalogue.Sync(ctx); err != nil {
		l.config.Logger.Error("catalogue sync failed", "error", err)
	}
}

// assetObserveLoop refreshes the C-130 splitter readiness observations of the
// same-origin window applications the authoritative origin registry binds,
// outside the application reconcile loop (KOSD-C-130). Each round replaces the
// stored observation of every bound application.
const assetObserveInterval = 10 * time.Second

// receiptRecoveryInterval bounds how long a pending confirmation whose write
// ended while the consumer was gone stays blocked before the kernel settles it
// from the authoritative terminal record (KOSD-C-123, KOSD-C-141).
const receiptRecoveryInterval = 10 * time.Second

// databaseVolumeInterval is how often the kernel reads the database volume
// operation object; the record has no watch source of its own (KOSD-C-39).
const databaseVolumeInterval = 5 * time.Second

// databaseVolumeLoop drives ConfigMap/kosd-database-volume-operation: it is the
// only consumer of operation.json and the only writer of status.json and
// origin.json (KOSD-C-39, KOSD-C-146).
func (l *kernelLoops) databaseVolumeLoop(ctx context.Context) {
	if l.databaseVolume == nil {
		return
	}
	if err := l.databaseVolume.Reconcile(ctx); err != nil {
		l.config.Logger.Error("database volume reconcile failed", "error", err)
	}
	ticker := time.NewTicker(databaseVolumeInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := l.databaseVolume.Reconcile(ctx); err != nil {
				l.config.Logger.Error("database volume reconcile failed", "error", err)
			}
		}
	}
}

// receiptRecoveryLoop settles persisted pending receipts whose write terminal
// is already known, so an expired preview reference, a restart or an ended
// session never keeps the instance or its catalogue offer blocked.
func (l *kernelLoops) receiptRecoveryLoop(ctx context.Context) {
	if l.config.ReceiptRecovery == nil {
		return
	}
	ticker := time.NewTicker(receiptRecoveryInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := l.config.ReceiptRecovery(ctx); err != nil {
				l.config.Logger.Error("instance receipt recovery failed", "error", err)
			}
		}
	}
}

func (l *kernelLoops) assetObserveLoop(ctx context.Context) {
	if l.config.AssetObserver == nil {
		return
	}
	ticker := time.NewTicker(assetObserveInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			l.observeWindowApplications(ctx)
		}
	}
}

// observeWindowApplications reads the routing snapshot and the origin claims,
// then probes each bound application's splitter pods.
func (l *kernelLoops) observeWindowApplications(ctx context.Context) {
	observer, ok := l.config.AssetObserver.(*windowrouting.ClusterAssetObserver)
	if !ok || observer == nil || l.config.Kube == nil {
		return
	}
	routing, err := l.config.windowRoutingReader().Read(ctx)
	if err != nil {
		if !errors.Is(err, windowrouting.ErrRoutingMissing) && !errors.Is(err, windowrouting.ErrRoutingInvalid) {
			l.config.Logger.Error("window routing read failed", "error", err)
		}
		return
	}
	claims, err := l.config.windowClaimStore().Read(ctx)
	if err != nil {
		if errors.Is(err, windowrouting.ErrClaimsMissing) {
			return
		}
		l.config.Logger.Error("window origin claims read failed", "error", err)
		return
	}
	if l.config.Dynamic == nil {
		return
	}
	applications, err := l.config.Dynamic.Resource(schema.GroupVersionResource{
		Group:    api.Group,
		Version:  v1beta1.Version,
		Resource: "applications",
	}).List(ctx, metav1.ListOptions{})
	if err != nil {
		l.config.Logger.Error("application list failed", "error", err)
		return
	}
	byUID := map[string]struct{ namespace, name string }{}
	for index := range applications.Items {
		object := &applications.Items[index]
		byUID[string(object.GetUID())] = struct{ namespace, name string }{
			namespace: object.GetNamespace(),
			name:      object.GetName(),
		}
	}
	for _, claim := range claims.Claims {
		if claim.Binding == nil || claim.Binding.ApplicationUID == "" {
			continue
		}
		target, ok := byUID[claim.Binding.ApplicationUID]
		if !ok {
			continue
		}
		observer.ObserveApplication(ctx, target.namespace, target.name, claim.Binding.ApplicationUID, routing)
	}
}

// sweepLoop hands every stored object of an observed class to its reconciler.
// The kernel has no watch source yet, so this is how an object that appeared
// after the process started reaches its loop; the reconciler's own requeue
// carries it from there (KOSD-C-06, KOSD-C-79).
func (l *kernelLoops) sweepLoop(ctx context.Context) {
	defer l.stopAllEventStreams()
	l.sweep(ctx)
	ticker := time.NewTicker(sweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-l.sweepNow:
			l.sweep(ctx)
		case <-ticker.C:
			l.sweep(ctx)
		}
	}
}

// credentialChanged drops every managed watch and wakes the sweep so the next
// round rebuilds observation streams with the new credential (KOSD-C-14).
func (l *kernelLoops) credentialChanged() {
	l.stopAllEventStreams()
	select {
	case l.sweepNow <- struct{}{}:
	default:
	}
}

// sweep lists one class at a time and enqueues every stored object, followed by
// the identifiers that disappeared since the last successful list. The kernel
// has no watch source, so a reconciler's cleanup round for a deleted object is
// reached only by this delivery (KOSD-C-79). A failed list is not a deletion:
// the previous snapshot stays and the next sweep retries it (KOSD-C-56).
func (l *kernelLoops) sweep(ctx context.Context) {
	l.sweepKernel(ctx)
	l.sweepExtensionClasses(ctx)
	l.sweepEvents(ctx)
}

// coreEventsResource is the core v1 Event resource the kernel observes
// (KOSD-C-78).
var coreEventsResource = schema.GroupVersionResource{Version: "v1", Resource: "events"}

// coreEventSeedAttempts bounds relisting when the observation period changes
// while a baseline List is in flight.
const coreEventSeedAttempts = 4

// now reads the loop clock, defaulting to time.Now.
func (l *kernelLoops) now() time.Time {
	if l.config.Now != nil {
		return l.config.Now()
	}
	return time.Now()
}

// sweepEvents lists core v1 Events only in the namespaces a controller's
// approved read grant covers and compares them with its baseline (KOSD-C-79,
// KOSD-C-118). An unreadable namespace or failed list is a continuity loss:
// the baseline is dropped so the next snapshot seeds silently, and no
// cluster-wide list is ever issued because that would leak unapproved IDs.
func (l *kernelLoops) sweepEvents(ctx context.Context) {
	if l.config.Controllers == nil || l.config.Dynamic == nil {
		l.stopAllEventStreams()
		return
	}
	observers := l.config.Controllers.EventObservers()
	if len(observers) == 0 {
		l.stopAllEventStreams()
		return
	}
	l.stopEventStreamsExcept(observers)
	for _, observer := range observers {
		var namespaces []string
		if l.config.EventReadNamespaces != nil {
			namespaces = l.config.EventReadNamespaces(observer.Component, observer.Controller)
		}
		namespaces = canonicalNamespaces(namespaces)
		key := observer.Component + "\x00" + observer.Controller
		for attempt := 0; attempt < coreEventSeedAttempts; attempt++ {
			epoch, active := l.config.Controllers.EventObservationEpoch(observer.Component, observer.Controller)
			if !active {
				l.stopEventStream(key)
				l.config.Controllers.ResetObservedEvents(observer.Component, observer.Controller)
				break
			}
			if len(namespaces) == 0 {
				l.stopEventStream(key)
				l.config.Controllers.ResetObservedEvents(observer.Component, observer.Controller)
				break
			}
			l.eventMu.Lock()
			existing := l.eventStreams[key]
			l.eventMu.Unlock()
			if existing != nil {
				if existing.matches(namespaces) && !existing.isLost() && existing.epoch == epoch {
					break
				}
				l.stopEventStream(key)
			}
			// Rebuilding an observation baseline is a continuity break: old queued
			// Event rounds become stale and this listing must not be replayed as
			// new events (KOSD-C-79).
			l.config.Controllers.ResetObservedEvents(observer.Component, observer.Controller)
			listEpoch, active := l.config.Controllers.EventObservationEpoch(observer.Component, observer.Controller)
			if !active {
				break
			}
			events, versions, err := l.listCoreEventsWithVersions(ctx, namespaces)
			if err != nil {
				l.config.Logger.Error("core Event sweep failed",
					"component", observer.Component, "controller", observer.Controller, "error", err)
				l.config.Controllers.ResetObservedEvents(observer.Component, observer.Controller)
				break
			}
			epoch, active = l.config.Controllers.SeedObservedEvents(observer.Component, observer.Controller, listEpoch, namespaces, events)
			if !active {
				// The observation period moved while the List was in flight. Drop
				// this batch and relist the current snapshot instead of binding
				// the new period to an old resourceVersion (KOSD-C-79).
				continue
			}
			stream, err := l.newCoreEventStream(ctx, observer, namespaces, versions, events, epoch)
			if err != nil {
				l.config.Logger.Error("core Event watch failed",
					"component", observer.Component, "controller", observer.Controller, "error", err)
				l.config.Controllers.ResetObservedEvents(observer.Component, observer.Controller)
				break
			}
			if currentEpoch, stillActive := l.config.Controllers.EventObservationEpoch(observer.Component, observer.Controller); !stillActive || currentEpoch != epoch {
				stream.stop()
				continue
			}
			l.eventMu.Lock()
			if l.eventStreams == nil {
				l.eventStreams = map[string]*coreEventStream{}
			}
			previous := l.eventStreams[key]
			l.eventStreams[key] = stream
			l.eventMu.Unlock()
			if previous != nil {
				previous.stop()
			}
			for _, attached := range stream.attachWatches() {
				go l.consumeCoreEventWatch(stream, attached.namespace, attached.watcher)
			}
			break
		}
	}
}

// listCoreEvents reads Events from each approved namespace separately so no
// cross-namespace listing grant is needed or requested (KOSD-C-118).
func (l *kernelLoops) listCoreEvents(ctx context.Context, namespaces []string) ([]extension.EventSnapshot, error) {
	events, _, err := l.listCoreEventsWithVersions(ctx, namespaces)
	return events, err
}

// listCoreEventsWithVersions also returns each approved namespace's baseline
// resourceVersion, which a watch resumes from without replaying the baseline
// as a change (KOSD-C-79).
func (l *kernelLoops) listCoreEventsWithVersions(ctx context.Context, namespaces []string) ([]extension.EventSnapshot, map[string]string, error) {
	events := make([]extension.EventSnapshot, 0)
	versions := make(map[string]string, len(namespaces))
	for _, namespace := range namespaces {
		list, err := l.config.Dynamic.Resource(coreEventsResource).Namespace(namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			return nil, nil, err
		}
		versions[namespace] = list.GetResourceVersion()
		for index := range list.Items {
			object := &list.Items[index]
			events = append(events, extension.EventSnapshot{
				Namespace:         object.GetNamespace(),
				Name:              object.GetName(),
				UID:               string(object.GetUID()),
				ResourceVersion:   object.GetResourceVersion(),
				CreationTimestamp: object.GetCreationTimestamp().Time,
			})
		}
	}
	return events, versions, nil
}

// coreEventStream is one observing controller's continuous core Event
// observation. The baseline list seeds its snapshot and every watch starts at
// that namespace's list resourceVersion (KOSD-C-79).
type coreEventStream struct {
	component    string
	controller   string
	epoch        uint64
	namespaces   []string
	namespaceSet map[string]bool
	mu           sync.Mutex
	events       map[string]extension.EventSnapshot
	active       bool
	lost         bool
	ctx          context.Context
	cancel       context.CancelFunc
	watches      map[string]watch.Interface
}

func coreEventKey(namespace, name string) string {
	return namespace + "\x00" + name
}

func (s *coreEventStream) matches(namespaces []string) bool {
	if len(s.namespaces) != len(namespaces) {
		return false
	}
	for index := range namespaces {
		if s.namespaces[index] != namespaces[index] {
			return false
		}
	}
	return true
}

func (s *coreEventStream) isLost() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lost
}

// coreEventWatch is one namespace's watch copied out before consumers start,
// so a consumer that loses continuity cannot race the starting loop's map read.
type coreEventWatch struct {
	namespace string
	watcher   watch.Interface
}

func (s *coreEventStream) attachWatches() []coreEventWatch {
	s.mu.Lock()
	defer s.mu.Unlock()
	attached := make([]coreEventWatch, 0, len(s.watches))
	for namespace, watcher := range s.watches {
		attached = append(attached, coreEventWatch{namespace: namespace, watcher: watcher})
	}
	sort.Slice(attached, func(i, j int) bool { return attached[i].namespace < attached[j].namespace })
	return attached
}

func (s *coreEventStream) stop() {
	s.mu.Lock()
	if s.cancel == nil {
		s.active = false
		s.mu.Unlock()
		return
	}
	watches := make([]watch.Interface, 0, len(s.watches))
	for _, watcher := range s.watches {
		watches = append(watches, watcher)
	}
	s.watches = nil
	cancel := s.cancel
	s.cancel = nil
	s.active = false
	s.mu.Unlock()
	cancel()
	for _, watcher := range watches {
		watcher.Stop()
	}
}

func (l *kernelLoops) newCoreEventStream(ctx context.Context, observer extension.EventObserver, namespaces []string, versions map[string]string, events []extension.EventSnapshot, epoch uint64) (*coreEventStream, error) {
	streamCtx, cancel := context.WithCancel(ctx)
	stream := &coreEventStream{
		component:    observer.Component,
		controller:   observer.Controller,
		epoch:        epoch,
		namespaces:   append([]string(nil), namespaces...),
		namespaceSet: make(map[string]bool, len(namespaces)),
		events:       make(map[string]extension.EventSnapshot, len(events)),
		active:       true,
		ctx:          streamCtx,
		cancel:       cancel,
		watches:      make(map[string]watch.Interface, len(namespaces)),
	}
	for _, namespace := range namespaces {
		stream.namespaceSet[namespace] = true
	}
	for _, event := range events {
		stream.events[coreEventKey(event.Namespace, event.Name)] = event
	}
	for _, namespace := range namespaces {
		watcher, err := l.config.Dynamic.Resource(coreEventsResource).Namespace(namespace).Watch(streamCtx,
			metav1.ListOptions{ResourceVersion: versions[namespace], AllowWatchBookmarks: true})
		if err != nil {
			stream.stop()
			return nil, fmt.Errorf("watch core Events in namespace %s: %w", namespace, err)
		}
		stream.watches[namespace] = watcher
	}
	return stream, nil
}

// consumeCoreEventWatch feeds live changes into one controller's snapshot and
// drops the whole observation on an unexpected close or error, so the next
// sweep rebuilds a silent baseline instead of replaying the gap (KOSD-C-79).
func (l *kernelLoops) consumeCoreEventWatch(stream *coreEventStream, namespace string, watcher watch.Interface) {
	for {
		select {
		case <-stream.ctx.Done():
			return
		case event, ok := <-watcher.ResultChan():
			if !ok {
				if stream.ctx.Err() != nil {
					return
				}
				l.loseCoreEventStream(stream, errors.New("core Event watch closed"))
				return
			}
			if event.Type == watch.Error {
				l.loseCoreEventStream(stream, errors.New("core Event watch reported an error"))
				return
			}
			l.applyCoreEventWatchEvent(stream, namespace, event)
		}
	}
}

func (l *kernelLoops) applyCoreEventWatchEvent(stream *coreEventStream, watchNamespace string, event watch.Event) {
	if event.Type == watch.Bookmark {
		return
	}
	object, err := meta.Accessor(event.Object)
	if err != nil {
		return
	}
	namespace := object.GetNamespace()
	if namespace == "" {
		namespace = watchNamespace
	}
	stream.mu.Lock()
	defer stream.mu.Unlock()
	if !stream.active || stream.lost || !stream.namespaceSet[namespace] {
		return
	}
	name := object.GetName()
	if name == "" {
		return
	}
	key := coreEventKey(namespace, name)
	switch event.Type {
	case watch.Deleted:
		delete(stream.events, key)
	case watch.Added, watch.Modified:
		stream.events[key] = extension.EventSnapshot{
			Namespace:         namespace,
			Name:              name,
			UID:               string(object.GetUID()),
			ResourceVersion:   object.GetResourceVersion(),
			CreationTimestamp: object.GetCreationTimestamp().Time,
		}
	default:
		return
	}
	snapshots := coreEventSnapshots(stream.events)
	l.config.Controllers.SyncObservedEventsAtEpoch(stream.component, stream.controller, stream.epoch, stream.namespaces, snapshots, l.now())
}

func (l *kernelLoops) loseCoreEventStream(stream *coreEventStream, reason error) {
	stream.mu.Lock()
	if !stream.active || stream.lost {
		stream.mu.Unlock()
		return
	}
	stream.lost = true
	stream.active = false
	watches := make([]watch.Interface, 0, len(stream.watches))
	for _, watcher := range stream.watches {
		watches = append(watches, watcher)
	}
	stream.watches = nil
	cancel := stream.cancel
	stream.cancel = nil
	stream.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	for _, watcher := range watches {
		watcher.Stop()
	}
	if l.config.Logger != nil {
		l.config.Logger.Warn("core Event observation continuity lost",
			"component", stream.component, "controller", stream.controller, "error", reason)
	}
	key := stream.component + "\x00" + stream.controller
	l.eventMu.Lock()
	if l.eventStreams[key] == stream && l.config.Controllers != nil {
		l.config.Controllers.ResetObservedEvents(stream.component, stream.controller)
	}
	l.eventMu.Unlock()
}

func coreEventSnapshots(events map[string]extension.EventSnapshot) []extension.EventSnapshot {
	snapshots := make([]extension.EventSnapshot, 0, len(events))
	for _, event := range events {
		snapshots = append(snapshots, event)
	}
	sort.Slice(snapshots, func(left, right int) bool {
		if snapshots[left].Namespace != snapshots[right].Namespace {
			return snapshots[left].Namespace < snapshots[right].Namespace
		}
		return snapshots[left].Name < snapshots[right].Name
	})
	return snapshots
}

func (l *kernelLoops) stopEventStream(key string) {
	l.eventMu.Lock()
	stream := l.eventStreams[key]
	if stream != nil {
		delete(l.eventStreams, key)
	}
	l.eventMu.Unlock()
	if stream != nil {
		stream.stop()
	}
}

// stopEventStreamsExcept ends streams whose observer left the set, so a
// withdrawn controller does not keep watching beside remaining observers
// (KOSD-C-79).
func (l *kernelLoops) stopEventStreamsExcept(observers []extension.EventObserver) {
	listed := make(map[string]bool, len(observers))
	for _, observer := range observers {
		listed[observer.Component+"\x00"+observer.Controller] = true
	}
	l.eventMu.Lock()
	if len(l.eventStreams) == 0 {
		l.eventMu.Unlock()
		return
	}
	stale := make([]*coreEventStream, 0)
	for key, stream := range l.eventStreams {
		if listed[key] {
			continue
		}
		delete(l.eventStreams, key)
		stale = append(stale, stream)
	}
	l.eventMu.Unlock()
	for _, stream := range stale {
		stream.stop()
	}
}

func (l *kernelLoops) stopAllEventStreams() {
	l.eventMu.Lock()
	streams := make([]*coreEventStream, 0, len(l.eventStreams))
	for key, stream := range l.eventStreams {
		delete(l.eventStreams, key)
		streams = append(streams, stream)
	}
	l.eventMu.Unlock()
	for _, stream := range streams {
		stream.stop()
		if l.config.Controllers != nil {
			l.config.Controllers.ResetObservedEvents(stream.component, stream.controller)
		}
	}
}

// canonicalNamespaces sorts and deduplicates one approved namespace set.
func canonicalNamespaces(namespaces []string) []string {
	unique := make([]string, 0, len(namespaces))
	seen := make(map[string]bool, len(namespaces))
	for _, namespace := range namespaces {
		if namespace == "" || seen[namespace] {
			continue
		}
		seen[namespace] = true
		unique = append(unique, namespace)
	}
	sort.Strings(unique)
	return unique
}

// sweepKernel lists the kernel classes the reconcilers observe.
func (l *kernelLoops) sweepKernel(ctx context.Context) {
	for _, kind := range l.observedKinds() {
		if err := l.enqueueKind(ctx, kind); err != nil {
			l.config.Logger.Error("kernel sweep failed", "kind", kind, "error", err)
		}
	}
}

// observedKinds returns the kernel classes the sweep lists, each once even when
// two reconcilers observe it.
func (l *kernelLoops) observedKinds() []string {
	kinds := make([]string, 0, len(l.observers))
	seen := map[string]bool{}
	add := func(kind string) {
		if seen[kind] {
			return
		}
		seen[kind] = true
		kinds = append(kinds, kind)
	}
	for _, observer := range l.observers {
		add(observer.kind)
	}
	if l.config.Projection != nil {
		if registry := l.config.Projection.Registry(); registry != nil {
			for _, controller := range registry.Controllers() {
				for _, observed := range controller.Observes {
					if observed.Group == api.Group {
						add(observed.Kind)
					}
				}
			}
		}
	}
	return kinds
}

// enqueueKind lists one kernel class across every namespace and enqueues one
// round per object to each reconciler observing it.
func (l *kernelLoops) enqueueKind(ctx context.Context, kind string) error {
	plural, known := api.ResourceName(kind)
	if !known {
		return nil
	}
	key := api.Group + "/" + kind
	return l.deliverClass(ctx, key, schema.GroupVersionResource{
		Group:    api.Group,
		Version:  v1beta1.GroupVersion.Version,
		Resource: plural,
	}, kind, l.observersOf(kind), false)
}

// sweepExtensionClasses lists the extension classes this process can reconcile
// and delivers their objects to the controller that manages them, so an
// installed extension's objects reach their loop (KOSD-C-79).
func (l *kernelLoops) sweepExtensionClasses(ctx context.Context) {
	if l.config.Controllers == nil {
		return
	}
	registry := l.config.Projection.Registry()
	if registry == nil {
		return
	}
	granted := map[string]bool{}
	if l.config.Kube != nil {
		read, err := extension.ReadGrantedGroups(ctx, l.config.Kube, extension.ControlPlaneRoleName)
		if err != nil {
			l.config.Logger.Error("control-plane extension read grant unreadable", "error", err)
			return
		}
		granted = read
	}
	for _, class := range registry.ObjectClasses() {
		if class.Resource == "" || len(class.Versions) == 0 {
			continue
		}
		allowed := true
		if l.config.Kube != nil {
			if granted != nil {
				allowed = granted[class.Group]
			} else {
				allowed = l.extensionReadAllowed(ctx, class)
			}
		}
		if !allowed {
			// The installation has not written the read grant for this group
			// yet; there is nothing to deliver and no failed sweep to report
			// (KOSD-C-04, KOSD-C-79). Report the wait once so the state is
			// observable, then keep it out of every sweep's log.
			classKey := class.GroupKind().String()
			if l.missingReadGrants == nil {
				l.missingReadGrants = map[string]bool{}
			}
			if !l.missingReadGrants[classKey] {
				l.config.Logger.Warn("extension class read grant not written yet; waiting for the installation to grant the group", "class", classKey, "group", class.Group)
				l.missingReadGrants[classKey] = true
			}
			continue
		}
		delete(l.missingReadGrants, class.GroupKind().String())
		key := class.Group + "/" + class.Kind
		if err := l.deliverClass(ctx, key, schema.GroupVersionResource{
			Group:    class.Group,
			Version:  class.Versions[0],
			Resource: class.Resource,
		}, class.Kind, nil, true); err != nil {
			l.config.Logger.Error("extension sweep failed", "class", class.GroupKind().String(), "error", err)
		}
	}
}

// extensionReadAllowed asks the API server whether this identity may list one
// class. It is used only when the installation has not rendered the control
// plane role yet: the review keeps a missing grant from becoming a failed
// sweep. The control-plane identity carries no create permission on reviews,
// so in a deployment this check reports false and the sweep waits.
func (l *kernelLoops) extensionReadAllowed(ctx context.Context, class extension.ObjectClass) bool {
	review := &authorizationv1.SelfSubjectAccessReview{
		Spec: authorizationv1.SelfSubjectAccessReviewSpec{
			ResourceAttributes: &authorizationv1.ResourceAttributes{
				Group:    class.Group,
				Resource: class.Resource,
				Verb:     "list",
			},
		},
	}
	result, err := l.config.Kube.AuthorizationV1().SelfSubjectAccessReviews().Create(ctx, review, metav1.CreateOptions{})
	if err != nil {
		return false
	}
	return result.Status.Allowed
}

// deliverClass lists one class and enqueues its stored objects to the kernel
// reconcilers and, when deliverExtension is set, to the extension controller
// that manages the class. Identifiers that were in the previous successful list
// but are gone now are delivered as well: a deletion reaches the reconciler
// that must clean up its downstream objects (KOSD-C-79).
func (l *kernelLoops) deliverClass(
	ctx context.Context,
	key string,
	gvr schema.GroupVersionResource,
	kind string,
	controllers []*reconcile.Controller,
	deliverExtension bool,
) error {
	list, err := l.config.Dynamic.Resource(gvr).List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	current := make(map[string]struct{}, len(list.Items))
	snapshot := make([]extension.ObjectSnapshot, 0, len(list.Items))
	for index := range list.Items {
		object := &list.Items[index]
		identifier := object.GetNamespace() + "/" + object.GetName()
		current[identifier] = struct{}{}
		snapshot = append(snapshot, extension.ObjectSnapshot{
			Namespace:   object.GetNamespace(),
			Name:        object.GetName(),
			Fingerprint: objectFingerprint(object),
		})
		request := reconcile.Request{Group: gvr.Group, Kind: kind, Namespace: object.GetNamespace(), Name: object.GetName()}
		for _, controller := range controllers {
			controller.Enqueue(request)
		}
	}
	if l.config.Controllers != nil {
		if deliverExtension {
			l.config.Controllers.SyncManagedClass(gvr.Group, kind, snapshot)
		}
		l.config.Controllers.SyncObservedClass(gvr.Group, kind, snapshot)
	}
	for identifier := range l.seen[key] {
		if _, present := current[identifier]; present {
			continue
		}
		namespace, name := splitIdentifier(identifier)
		request := reconcile.Request{Group: gvr.Group, Kind: kind, Namespace: namespace, Name: name}
		for _, controller := range controllers {
			controller.Enqueue(request)
		}
	}
	l.seen[key] = current
	return nil
}

// objectFingerprint captures object identity and the fields whose change C-79
// defines as a trigger: spec, status, and the deletion request. A same-name
// replacement has a new UID and wakes an observer; other metadata churn does not.
func objectFingerprint(object *unstructured.Unstructured) string {
	fingerprint := map[string]any{"uid": string(object.GetUID())}
	for _, field := range []string{"spec", "status"} {
		if value, present := object.Object[field]; present {
			fingerprint[field] = value
		}
	}
	if timestamp, present, _ := unstructured.NestedString(object.Object, "metadata", "deletionTimestamp"); present {
		fingerprint["deletionTimestamp"] = timestamp
	}
	encoded, err := json.Marshal(fingerprint)
	if err != nil {
		return object.GetResourceVersion()
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}

// observersOf returns every reconciler triggered by one kernel class.
func (l *kernelLoops) observersOf(kind string) []*reconcile.Controller {
	controllers := make([]*reconcile.Controller, 0, 1)
	for _, observer := range l.observers {
		if observer.kind == kind {
			controllers = append(controllers, observer.controller)
		}
	}
	return controllers
}

// splitIdentifier reverses the namespace/name key a sweep stores.
func splitIdentifier(identifier string) (string, string) {
	for index := 0; index < len(identifier); index++ {
		if identifier[index] == '/' {
			return identifier[:index], identifier[index+1:]
		}
	}
	return "", identifier
}

// versionSource answers the registered version of one capability, which is what
// a volume's status records (KOSD-C-38).
type versionSource struct {
	catalogue *provider.Catalogue
}

// Version implements volume.CapabilitySource.
func (s versionSource) Version(ctx context.Context, name string) (string, bool, error) {
	registered, err := s.catalogue.Capabilities(ctx)
	if err != nil {
		return "", false, err
	}
	for _, capability := range registered {
		if capability.Name == name {
			return capability.Version, true, nil
		}
	}
	return "", false, nil
}

// referenceGate reports the extension objects that declare a reference to one
// kernel object (KOSD-C-19). The gate reads the current projection, so a
// component installed after the process started holds its references too.
type referenceGate struct {
	dynamic    dynamic.Interface
	projection *Projection
}

// Referrers implements volume.ReferenceGate.
func (g referenceGate) Referrers(ctx context.Context, target write.Ref) ([]v1beta1.ObjectRef, error) {
	return extension.Referrers(ctx, g.dynamic, g.projection.Registry(), target)
}

// endpointFacts answers the two declarations C-43 requires before an http.path
// endpoint is accepted. No package field declares path safety yet, so a
// path-prefix shape stays refused, which is ADR-008's default.
type endpointFacts struct {
	catalogue *provider.Catalogue
}

// PathSafe implements endpoint.Facts.
func (f endpointFacts) PathSafe(context.Context, write.Ref) (bool, error) {
	return false, nil
}

// CapabilityRegistered implements endpoint.Facts.
func (f endpointFacts) CapabilityRegistered(ctx context.Context, capability string) (bool, error) {
	registered, err := f.catalogue.Capabilities(ctx)
	if err != nil {
		return false, err
	}
	for _, candidate := range registered {
		if candidate.Name == capability {
			return true, nil
		}
	}
	return false, nil
}
