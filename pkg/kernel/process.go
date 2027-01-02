package kernel

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	apiextensionsclientset "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/transport"

	"github.com/tsic404/kos-sdk/manifest"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/access"
	"github.com/tsic404/kosd/pkg/apps"
	"github.com/tsic404/kosd/pkg/apptoken"
	"github.com/tsic404/kosd/pkg/budget"
	"github.com/tsic404/kosd/pkg/catalogue"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/credential"
	"github.com/tsic404/kosd/pkg/degrade"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/instance"
	"github.com/tsic404/kosd/pkg/legacyremoval"
	"github.com/tsic404/kosd/pkg/maintenance"
	"github.com/tsic404/kosd/pkg/pages"
	"github.com/tsic404/kosd/pkg/panel"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/pkg/settings"
	terminalpkg "github.com/tsic404/kosd/pkg/terminal"
	"github.com/tsic404/kosd/pkg/upgrade"
	"github.com/tsic404/kosd/pkg/windowrouting"
	"github.com/tsic404/kosd/pkg/windowverification"
	"github.com/tsic404/kosd/pkg/write"
	"github.com/tsic404/kosd/pkg/writeexec"
)

// Process is one running control-plane process: the read projection served over
// HTTP and every kernel reconcile loop, in a single process (ADR-011).
type Process struct {
	// Server is the HTTP surface the process serves.
	Server *http.Server

	store  *identity.Store
	tokens *identity.AppTokens
	domain *controlplane.Server
	// credentialFailure reports a configured private credential entry that
	// stopped serving (KOSD-C-112).
	credentialFailure chan error
	// windowVerificationFailure reports a configured private window token
	// check that stopped serving (KOSD-C-131).
	windowVerificationFailure chan error
	close                     sync.Once
}

// Start builds the process and starts its background work. The caller serves
// Server and ends the process by cancelling ctx; Close releases the resources
// the process opened.
func Start(ctx context.Context, options Options) (*Process, error) {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	return start(ctx, options, logger)
}

func start(ctx context.Context, options Options, logger *slog.Logger) (*Process, error) {
	slog.SetDefault(logger)
	namespace := options.Namespace
	if namespace == "" {
		namespace = api.SystemNamespace
	}

	consoleOrigin, err := legacyremoval.ParseConsoleOrigin(os.Getenv(identity.ConsoleOriginEnv))
	if err != nil {
		return nil, fmt.Errorf("console origin configuration: %w", err)
	}
	var managedSource *managedProjection
	var restConfig *rest.Config
	if dir, external := managedProjectionDirectory(options); external {
		managedSource = newManagedProjection(dir, time.Now, logger)
		managedSource.refresh()
		restConfig = managedSource.restConfig()
	} else {
		var err error
		restConfig, err = clusterConfig(options.Kubeconfig)
		if err != nil {
			return nil, err
		}
	}
	restConfig.WrapTransport = transport.Wrappers(restConfig.WrapTransport, reference.WrapTransport)
	dynamicClient, err := dynamic.NewForConfig(restConfig)
	if err != nil {
		return nil, fmt.Errorf("build kubernetes client: %w", err)
	}
	discoveryClient, err := discovery.NewDiscoveryClientForConfig(restConfig)
	if err != nil {
		return nil, fmt.Errorf("build discovery client: %w", err)
	}
	apiextensionsClient, err := apiextensionsclientset.NewForConfig(restConfig)
	if err != nil {
		return nil, fmt.Errorf("build object definition client: %w", err)
	}
	kubeClient, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return nil, fmt.Errorf("build run kernel client: %w", err)
	}
	// The preview key ring is read from the hosting cluster under this
	// process's own ServiceAccount, never through the managed-cluster client
	// (KOSD-C-140). Without that identity the ring answers unavailable while
	// the rest of the control plane keeps serving.
	previewKube, err := previewKeyringClient()
	if err != nil {
		logger.Warn("preview key ring reads are unavailable", "error", err)
	}
	var credentialSeams installationCredentialSeams
	if managedSource != nil {
		recordsDir := options.CredentialRecordsDir
		if recordsDir == "" {
			recordsDir = credential.AccessDirectory
		}
		credentialSeams = newExternalCredentialSeams(namespace, dynamicClient, kubeClient, recordsDir, logger)
	} else {
		credentialSeams = newInstallationCredentialSeams(namespace, dynamicClient, kubeClient, logger)
	}
	switch options.ControllerRuntimeMode {
	case "", ControllerRuntimeExternal:
	default:
		return nil, fmt.Errorf("unknown -controller-runtime %q: want empty or external", options.ControllerRuntimeMode)
	}
	var executor controlplane.TerminalExecutor
	switch options.TerminalExecutor {
	case "":
	case "kubernetes":
		executor = &terminalpkg.Kubernetes{Client: kubeClient, Config: restConfig}
	default:
		return nil, fmt.Errorf("unknown -terminal-executor %q: want empty or kubernetes", options.TerminalExecutor)
	}

	store, err := identity.Open(ctx, identity.OpenOptions{Path: options.DatabasePath})
	if err != nil {
		return nil, err
	}

	projection := NewProjection()
	// The window tokens live in the control-plane database and are written by
	// the account layer, so the process that serves the accounts also serves
	// the token table the window host takes a token from (KOSD-C-75,
	// KOSD-C-86).
	windowTokens, err := identity.NewAppTokens(store, projection)
	if err != nil {
		store.Close()
		return nil, err
	}
	banner := processBanner{state: &degrade.Static{}}
	protection := degrade.NewProtection(degrade.ProtectionConfig{ThresholdBytes: options.MemoryLimit})
	trail := identity.AuditTrail{Store: store}
	// The instance change history shares the control-plane database with the
	// audit trail (C-123): the application loop writes it and the per-instance
	// reads serve it.
	changes := identity.ChangeLedger{Store: store}
	accounts := identity.New(store, identity.Config{
		Owned:       identity.ClusterOwnedObjects{Dynamic: dynamicClient},
		Preferences: projection,
		Auditor:     trail,
		AppTokens:   windowTokens,
		// KOSD-C-136: the original console session cookie is issued only when
		// the deployment configured the console HTTPS origin (KOSD-C-137).
		ConsoleSessions: consoleOrigin.Configured(),
		Log:             logger,
	})
	// The upgrade preflight record shares the control-plane database with the
	// accounts, and its two writes are the Owner's (KOSD-C-59, KOSD-C-88).
	resources := resourcesOf(discoveryClient)
	// The installation registers the controller backends it started; this
	// process probes them and dispatches their reconcile triggers (ADR-049).
	// A process that hosts its own implementation supplies ControllerSource and
	// keeps its readiness out of this installation-owned seam.
	runtimeManager := NewRuntimeManager(RuntimeManagerOptions{
		Kube:        kubeClient,
		Namespace:   namespace,
		Dynamic:     dynamicClient,
		Definitions: extension.ClusterDefinitions{Client: dynamicClient},
		Resources:   resources,
		Unsupported: options.ControllerRuntimeMode != "",
		Log:         logger,
	})
	var controllerReadiness extension.ControllerReadiness
	controllerSource := options.ControllerSource
	if controllerSource == nil {
		controllerReadiness = runtimeManager
		controllerSource = runtimeManager.Dispatch
	}
	kernelWriter := &write.Writer{
		Dynamic:   dynamicClient,
		Resources: resources,
		Scope:     write.Scope{SystemNamespace: namespace},
	}
	endpoint, certificate, err := webhookEndpoint(options.WebhookAddress, options.WebhookURL, options.WebhookService)
	if err != nil {
		store.Close()
		return nil, err
	}
	var ordering *reference.Service
	var webhookUp atomic.Bool
	if endpoint.URL != "" || endpoint.Service != nil {
		ordering = reference.NewService(&reference.Service{
			Dynamic:  dynamicClient,
			Resolver: referenceResolver{projection: projection},
			Registry: &reference.ConfigMapRegistry{Dynamic: dynamicClient, Namespace: namespace},
			Terminal: reference.AuditTerminal{Path: options.AuditLogPath},
			Endpoint: endpoint,
			Ready:    webhookUp.Load,
			Log:      logger,
		})
	}
	maintenanceFlow := &maintenance.Service{
		Dynamic: dynamicClient,
		Writer:  kernelWriter,
		Pods:    maintenance.Cluster{Kube: kubeClient},
		Auditor: trail,
		Log:     logger,
	}
	artifacts := extension.DirectoryArtifacts{Root: options.PackagesPath}
	// The upgrade preflight reads declarations; the install pass is the
	// installer the loops build from their own config, so the definition
	// source belongs there (ADR-046).
	componentInstaller := &extension.Installer{
		Dynamic:       dynamicClient,
		Namespace:     namespace,
		Resources:     resources,
		Artifacts:     artifacts,
		Status:        kernelWriter,
		Admission:     kubeClient,
		Webhook:       webhookOf(endpoint),
		ConsoleOrigin: options.ConsoleOrigin,
	}
	upgrades := upgrade.New(upgrade.Config{
		Store: store,
		Platform: &upgrade.Flow{
			Maintenance:  maintenanceFlow,
			Applications: upgrade.ClusterApplications{Dynamic: dynamicClient},
			Nodes:        upgrade.ClusterNodes{Dynamic: dynamicClient},
		},
		// The same installer reads the installed extensions' framework
		// declarations, which the platform preflight judges against the target
		// release's declared framework API version set (KOSD-C-16).
		Frameworks: componentInstaller,
		Extensions: componentInstaller,
		Installed:  projection,
		Auditor:    trail,
		Log:        logger,
	})
	catalogueService := catalogue.New(projection, dynamicClient)
	// The catalogue offer records and the instance action receipts share the
	// control-plane database with the audit trail, so the catalogue sync and
	// the confirmations order against the same store (KOSD-C-141).
	offerLedger := identity.OfferLedger{Store: store}
	receiptLedger := identity.ReceiptLedger{Store: store}
	catalogueService.Offers = offerLedger
	controllers := extension.NewControllerSet(extension.DefaultFailureThreshold)
	// The stop judgement reads the same in-flight count the loops maintain, so
	// a stopping component never reports stopped while a round still runs
	// (KOSD-C-111).
	runtimeManager.inFlight = controllers.InFlight
	owner := firstOwnerName(ctx, store)
	// The C-130 asset readiness observer probes splitter pods directly outside
	// the application reconcile loop (KOSD-C-130).
	assetObserver := windowrouting.NewClusterAssetObserver(kubeClient, nil, time.Now)
	loops, err := newKernelLoops(loopConfig{
		Dynamic:             dynamicClient,
		Namespace:           namespace,
		Resources:           resources,
		Writer:              kernelWriter,
		Projection:          projection,
		Kube:                kubeClient,
		Catalogue:           catalogueService,
		Artifacts:           artifacts,
		Definitions:         extension.ClusterDefinitions{Client: dynamicClient},
		Controllers:         controllers,
		ControllerSource:    controllerSource,
		Readiness:           controllerReadiness,
		EventReadNamespaces: runtimeManager.EventReadNamespaces,
		Ordering:            ordering,
		Webhook:             webhookOf(endpoint),
		BackupRoot:          options.BackupRoot,
		BackupImage:         options.BackupImage,
		MigrationImage:      options.MigrationImage,
		Changes:             changes,
		Owner:               owner,
		ConsoleOrigin:       options.ConsoleOrigin,
		AssetObserver:       assetObserver,
		Logger:              logger,
	})
	if err != nil {
		windowTokens.Close()
		store.Close()
		return nil, err
	}
	if managedSource != nil {
		managedSource.SetOnChange(loops.credentialChanged)
		go managedSource.Run(ctx)
	}
	terminalIdle := func(ctx context.Context) (int, *controlplane.Error) {
		values, err := store.SettingValues(ctx, extension.SettingScopeCluster, "")
		if err != nil {
			return 0, &controlplane.Error{
				Code:        controlplane.CodeDatabaseUnavailable,
				Message:     "控制面数据库不可用，无法读取终端空闲配置",
				Stage:       controlplane.StageRead,
				Retryable:   true,
				SideEffects: controlplane.SideEffectsNone,
			}
		}
		minutes, ok := controlplane.TerminalIdleMinutes(values[controlplane.TerminalIdleSettingID])
		if !ok {
			return 0, &controlplane.Error{
				Code:        controlplane.CodeInternal,
				Message:     "已存的终端空闲配置无效",
				Stage:       controlplane.StageRead,
				SideEffects: controlplane.SideEffectsNone,
			}
		}
		return minutes, nil
	}
	authorizer := identity.Authorizer{Policy: &access.Policy{
		Objects:    controlplane.NewClusterSource(dynamicClient),
		Extensions: projection,
		Ownership:  trail,
	}}
	extensionWriter, err := extensionWriterClient(options)
	if err != nil {
		windowTokens.Close()
		store.Close()
		return nil, err
	}
	legacyStore := legacyremoval.NewStore(store.DB(), time.Now)
	legacyCatalog := newLegacyCatalog(store, projection, dynamicClient, authorizer, runtimeManager)
	fenceGate := &legacyremoval.FenceGate{
		Store: legacyStore, Catalog: legacyCatalog,
		Inventory: &runtimeInventory{runtime: runtimeManager, catalog: legacyCatalog},
	}
	var legacyExecutor legacyremoval.Executor
	if options.ExtensionWriterURL != "" {
		legacyExecutor = &writeexec.LegacyExecutor{
			URL:             strings.TrimSuffix(options.ExtensionWriterURL, "/"),
			CallerTokenFile: options.ServiceAccountTokenFile,
		}
	}
	domain, err := controlplane.New(controlplane.Config{
		Dynamic:            dynamicClient,
		Namespace:          namespace,
		Extensions:         projection,
		ExtensionInstalls:  projection,
		ExtensionWriter:    extensionWriter,
		Ownership:          trail,
		UserWriteAdmission: fenceAdmission{gate: fenceGate},
		Controllers:        controllers,
		Catalogue:          catalogueService,
		// The release judge reads the live declaration, the registered inventory
		// and the dependency edges, so the control plane can refuse the three
		// blocked states separately (KOSD-C-102).
		ComponentRelease: &extension.Gate{
			Dynamic:   dynamicClient,
			Resources: resources,
			Status:    kernelWriter,
			Artifacts: artifacts,
			Namespace: namespace,
			// The release judge consults the projection this process publishes,
			// so a substitute is judged against what is served now rather than a
			// record of what it once registered (C-28, C-101).
			Served: projection.Registry,
		},
		Authorizer:  authorizer,
		Auditor:     trail,
		Actor:       identity.Operator,
		Degradation: banner.state,
		Protection:  protection,
		References:  ordering,
		Definitions: clusterDefinitions{client: apiextensionsClient},
		Logs:        controlplane.NewClusterLogs(kubeClient),
		// Channel credentials are the control plane's own Secret: the executor
		// identity never sees them (KOSD-C-14, NOTIFY-C-5).
		ChannelCredentials: credentialSeams.Store,
		Terminal: controlplane.TerminalConfig{
			Console:     identity.TerminalSessions{Service: accounts, Store: store},
			Audit:       identity.TerminalAuditTrail{Store: store},
			Extensions:  projection,
			Executor:    executor,
			Boundary:    terminalpkg.Boundary{NodeIsolated: options.TerminalNodeIsolated},
			IdleTimeout: terminalIdle,
		},
		Log: logger,
	})
	if err != nil {
		windowTokens.Close()
		store.Close()
		return nil, err
	}
	fenceGate.RecoverWrites = recoverAdmittedWrite(domain)
	legacyService := legacyremoval.NewService(legacyremoval.Config{
		Store: legacyStore, Sessions: accounts, Catalog: legacyCatalog,
		Gate: fenceGate, Executor: legacyExecutor, Origin: consoleOrigin, Log: logger,
	})

	settingsService := settings.New(projection, store, settings.Config{Auditor: trail})
	// The app-center instance action projection is ready only when this build
	// registered the six v1 routes and the contribution declares them
	// (APPSTORE-C-87).
	instanceActionRoutes := map[string]bool{}
	for _, route := range extension.InstanceActionRoutePrototypes() {
		instanceActionRoutes[route] = true
	}
	pagesService := panel.New(projection, panel.Config{
		Dynamic:         dynamicClient,
		Audit:           store,
		Banners:         banner,
		Catalogue:       catalogueService,
		Applications:    func() []manifest.AppManifest { return panel.WindowApplications(projection.Apps()) },
		Artifacts:       artifacts,
		Preflights:      upgrades,
		Settings:        settingsService,
		Members:         memberSource{store: store},
		Terminal:        domain,
		InstanceActions: panel.AppCenterInstanceActions{Routes: instanceActionRoutes},
		RowProjector: panel.AppCenterRowProjector{
			Source:     controlplane.NewClusterSource(dynamicClient),
			Authorizer: authorizer,
			Offers:     offerLedger,
		},
		// The installation-scoped reads belong to the namespace this process
		// runs in; a non-default installation must read its own objects
		// (KOSD-C-140).
		NotificationSecrets: credentialSeams.Page,
	})
	appsService := apps.New(projection)
	settingsAPI := settings.NewAPI(settingsService).Handler()
	catalogueAPI := catalogue.NewAPI(catalogueService).Handler()
	pagesAPI := pages.NewAPI(pagesService, authorizer)
	appsAPI := apps.NewAPI(appsService).Handler()
	upgradesAPI := upgrade.NewAPI(upgrades).Handler()
	instanceService := instance.New(instance.Config{
		Source:     controlplane.NewClusterSource(dynamicClient),
		Authorizer: authorizer,
		Changes:    changes,
		Receipts:   receiptLedger,
		Offers:     offerLedger,
		Terminal:   reference.AuditTerminal{Path: options.AuditLogPath},
		// The preview key ring is read from the hosting cluster and the
		// installation identity is the namespace this process runs in
		// (KOSD-C-140).
		PreviewRefs:  installationPreviewRefs(namespace, previewKube),
		Dynamic:      dynamicClient,
		Installation: namespace,
	})
	loops.config.ReceiptRecovery = instanceService.RecoverPending
	instancesAPI := instance.NewAPI(instanceService).Handler()
	shell := http.NewServeMux()
	shell.Handle("/api/v1/settings", settingsAPI)
	shell.Handle("/api/v1/settings/", settingsAPI)
	shell.Handle("/api/v1/catalogue/", catalogueAPI)
	shell.Handle("/api/v1/pages", pagesAPI.Handler())
	shell.Handle("/api/v1/pages/", pagesAPI.Handler())
	shell.Handle("/api/v1/apps", appsAPI)
	shell.Handle("/api/v1/upgrade-preflights", upgradesAPI)
	shell.Handle("/api/v1/upgrade-preflights/", upgradesAPI)
	shell.Handle("/api/v1/upgrade-requests", upgradesAPI)
	shell.Handle("/api/v1/instances/", instancesAPI)
	shell.Handle("/", domain.Handler())
	root := Gate{
		Accounts:      accounts,
		Tokens:        windowTokens,
		Policy:        authorizer.Policy,
		Domain:        domain,
		Pages:         pagesAPI,
		LegacyRemoval: legacyremoval.NewHandler(legacyService),
		Next:          shell,
	}.Handler()
	server := &http.Server{Addr: options.Address, Handler: root, ReadHeaderTimeout: 10 * time.Second}

	// The reference admission endpoint is a second, TLS-only listener: the
	// running kernel calls it over https, and its certificate is the CA bundle
	// the install pass writes into the configuration (C-99, C-100).
	var webhookServer *http.Server
	if certificate != nil {
		admission := http.NewServeMux()
		admission.Handle(reference.WebhookPath+"/", ordering.AdmissionHandler())
		webhookServer = &http.Server{
			Handler:           admission,
			TLSConfig:         &tls.Config{Certificates: []tls.Certificate{*certificate}, MinVersion: tls.VersionTLS12},
			ReadHeaderTimeout: 10 * time.Second,
		}
		// The endpoint is ready only once its listener is bound: the install
		// pass may publish the configuration as soon as the loop starts, and a
		// published configuration must point at a socket that answers (C-99).
		listener, err := net.Listen("tcp", options.WebhookAddress)
		if err != nil {
			windowTokens.Close()
			store.Close()
			return nil, fmt.Errorf("reference admission endpoint: %w", err)
		}
		webhookUp.Store(true)
		go func() {
			if err := webhookServer.ServeTLS(listener, "", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
				webhookUp.Store(false)
				logger.Error("reference admission endpoint stopped", "error", err)
			}
		}()
	}

	// One sample before serving keeps the probe answerable from the first
	// request instead of reporting an unmeasured process (KOSD-C-57).
	protection.Sample(ctx, memoryReader{})
	go sampleMemory(ctx, protection)
	// The install pass, the catalogue sync and every kernel reconcile loop are
	// the write path ADR-011 puts in this process. Without them nothing writes
	// an Application's status or its downstream workload.
	if options.ControllerSource == nil {
		// One synchronous refresh keeps the first install pass from reporting a
		// backend that is already registered as merely starting.
		refreshCtx, refreshCancel := context.WithTimeout(ctx, controllerRuntimeTimeout)
		runtimeManager.Refresh(refreshCtx)
		refreshCancel()
		go runtimeManager.Run(ctx)
	}
	go loops.run(ctx)
	runLegacyRemovalLoops(ctx, legacyService, fenceGate, legacyCatalog, legacyRemovalInterval)
	// The private single-use credential entry runs only when the installation
	// gives it an address; the backend then reaches it over mutual TLS
	// (KOSD-C-112 to KOSD-C-114). A configured entry that cannot serve leaves
	// every delivery without an input, so its failure reaches the process exit
	// path instead of staying a log line.
	credentialFailure := startCredentialEntry(ctx, options, credentialSeams.Entry, logger)
	// The private per-request window token check runs only when the
	// installation gives it an address; an approved backend then asks it over
	// mutual TLS on every protected request (KOSD-C-131). A configured check
	// that cannot serve leaves every protected entry without an authority, so
	// its failure reaches the process exit path like the credential entry's.
	windowVerificationSeams := newInstallationWindowVerificationSeams(namespace, kubeClient, windowTokens, logger)
	windowVerificationFailure := startWindowVerificationEntry(ctx, options, windowVerificationSeams.Entry, logger)
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			logger.Error("graceful shutdown failed", "error", err)
		}
		if webhookServer != nil {
			// Withdraw the configuration before the listener stops: a gate
			// that keeps pointing at a stopped endpoint would deny every
			// selected write until the next start (C-99).
			webhookUp.Store(false)
			if err := componentInstaller.WithdrawReferenceWebhook(shutdown); err != nil {
				logger.Error("reference admission configuration withdrawal failed", "error", err)
			}
			if err := webhookServer.Shutdown(shutdown); err != nil {
				logger.Error("reference admission shutdown failed", "error", err)
			}
		}
	}()

	logger.Info("kos-control-plane started", "address", options.Address, "database", options.DatabasePath, "packages", options.PackagesPath)
	return &Process{
		Server: server, store: store, tokens: windowTokens,
		domain: domain, credentialFailure: credentialFailure,
		windowVerificationFailure: windowVerificationFailure,
	}, nil
}

// startCredentialEntry starts the private credential entry when the
// installation configured an address, and returns the channel its failure
// arrives on. A nil channel means no entry is configured, so a failure there is
// not a process failure (KOSD-C-112).
func startCredentialEntry(ctx context.Context, options Options, handler http.Handler, log *slog.Logger) chan error {
	if options.CredentialAddress == "" {
		return nil
	}
	failure := make(chan error, 1)
	go func() {
		if err := credential.Serve(ctx, credential.ServerOptions{
			Address:      options.CredentialAddress,
			Handler:      handler,
			CertFile:     options.CredentialCertFile,
			KeyFile:      options.CredentialKeyFile,
			ClientCAFile: options.CredentialClientCAFile,
			Log:          log,
		}); err != nil {
			log.Error("channel credential entry stopped", "error", err)
			failure <- err
		}
	}()
	return failure
}

// startWindowVerificationEntry starts the private per-request window token
// check when the installation configured an address, and returns the channel
// its failure arrives on (KOSD-C-131).
func startWindowVerificationEntry(ctx context.Context, options Options, handler http.Handler, log *slog.Logger) chan error {
	if options.WindowVerificationAddress == "" {
		return nil
	}
	failure := make(chan error, 1)
	go func() {
		if err := windowverification.Serve(ctx, windowverification.ServerOptions{
			Address:      options.WindowVerificationAddress,
			Handler:      handler,
			CertFile:     options.WindowVerificationCertFile,
			KeyFile:      options.WindowVerificationKeyFile,
			ClientCAFile: options.WindowVerificationClientCAFile,
			Log:          log,
		}); err != nil {
			log.Error("window verification entry stopped", "error", err)
			failure <- err
		}
	}()
	return failure
}

// Serve answers requests until the process is asked to stop.
func (p *Process) Serve() error {
	served := make(chan error, 1)
	go func() {
		served <- p.Server.ListenAndServe()
	}()
	select {
	case err := <-served:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	case err := <-p.credentialFailure:
		// The API keeps answering, but a configured credential entry that
		// cannot serve is a failed process, not a warning (KOSD-C-112).
		_ = p.Server.Close()
		return fmt.Errorf("channel credential entry: %w", err)
	case err := <-p.windowVerificationFailure:
		_ = p.Server.Close()
		return fmt.Errorf("window verification entry: %w", err)
	}
}

// Close releases the process resources. It is safe to call more than once.
func (p *Process) Close() {
	p.close.Do(func() {
		p.domain.Close()
		p.tokens.Close()
		p.store.Close()
	})
}

// firstOwnerName reads the global Owner's username. An installation that has
// not delivered its first Owner yet leaves the restore preflight without the
// Owner exemption, which is the conservative direction.
func firstOwnerName(ctx context.Context, store *identity.Store) string {
	owner, err := store.FirstOwner(ctx)
	if err != nil {
		return ""
	}
	return owner.Username
}

// clusterDefinitions reads the object definition manifests the release ships
// and reports the kinds that no longer serve the version the control plane
// requires (KOSD-C-16). The process either has a usable object model or refuses
// to start, never serving half of one (KOSD-C-56).
type clusterDefinitions struct {
	client apiextensionsclientset.Interface
}

// MissingDefinitions implements controlplane.Definitions.
func (d clusterDefinitions) MissingDefinitions(ctx context.Context, group, version string, kinds []string) ([]string, error) {
	list, err := d.client.ApiextensionsV1().CustomResourceDefinitions().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list object definitions: %w", err)
	}
	served := map[string]bool{}
	for index := range list.Items {
		definition := &list.Items[index]
		if definition.Spec.Group != group {
			continue
		}
		for _, candidate := range definition.Spec.Versions {
			if candidate.Name == version && candidate.Served {
				served[definition.Spec.Names.Kind] = true
			}
		}
	}
	missing := make([]string, 0, len(kinds))
	for _, kind := range kinds {
		if !served[kind] {
			missing = append(missing, kind)
		}
	}
	return missing, nil
}

// memoryReader feeds the degradation protection the same process memory
// measurement the budget declares (KOSD-C-57).
type memoryReader struct{}

// ReadMemory implements degrade.MemoryReader.
func (memoryReader) ReadMemory(ctx context.Context) (int64, error) {
	return budget.ProcessMemory(ctx)
}

// sampleMemory keeps the degradation protection measurable (KOSD-C-57).
func sampleMemory(ctx context.Context, protection *degrade.Protection) {
	ticker := time.NewTicker(memorySampleInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			protection.Sample(ctx, memoryReader{})
		}
	}
}

// processBanner exposes the process-wide degradation notice to the page shell
// (KOSD-C-56).
type processBanner struct {
	state *degrade.Static
}

// Banner implements panel.Banners.
func (b processBanner) Banner() *degrade.Notice { return b.state.State().Notice }

// resourcesOf resolves every kernel kind and the native kinds an extension
// controller may write (KOSD-C-04), the map the write path needs.
func resourcesOf(client discovery.DiscoveryInterface) map[schema.GroupKind]string {
	resources := make(map[schema.GroupKind]string, len(api.Kinds()))
	for _, kind := range api.Kinds() {
		if name, ok := api.ResourceName(kind); ok {
			resources[schema.GroupKind{Group: api.Group, Kind: kind}] = name
		}
	}
	for _, groupVersion := range []schema.GroupVersion{
		{Version: "v1"}, {Group: "apps", Version: "v1"}, {Group: "batch", Version: "v1"},
		{Group: "rbac.authorization.k8s.io", Version: "v1"},
	} {
		list, err := client.ServerResourcesForGroupVersion(groupVersion.String())
		if err != nil {
			continue
		}
		for _, resource := range list.APIResources {
			if strings.Contains(resource.Name, "/") {
				continue
			}
			key := schema.GroupKind{Group: groupVersion.Group, Kind: resource.Kind}
			if _, known := resources[key]; !known {
				resources[key] = resource.Name
			}
		}
	}
	return resources
}

// The client rate budget of the control-plane clients. client-go's default
// (5 QPS, burst 10) is sized for a CLI, not for a process that writes every
// installed component's status, inventory and registration in one install
// pass: a full system-application set spends the pass deadline waiting on the
// limiter, and the components behind the last one it served are cancelled.
// 50/100 completes a full pass well inside installPassTimeout and leaves room
// for the reconcile loops that share these clients.
const (
	controlPlaneQPS   = 50
	controlPlaneBurst = 100
)

// inClusterConfig reads this process's own ServiceAccount configuration in the
// cluster that hosts it. It is a variable so tests can stand a hosting cluster
// in place of the pod's fixed ServiceAccount path.
var inClusterConfig = rest.InClusterConfig

// clusterConfig builds the client configuration: the given kubeconfig, or the
// service account the control plane runs under.
func clusterConfig(kubeconfig string) (*rest.Config, error) {
	var config *rest.Config
	var err error
	if kubeconfig != "" {
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
		if err != nil {
			return nil, fmt.Errorf("read kubeconfig %s: %w", kubeconfig, err)
		}
	} else {
		config, err = inClusterConfig()
		if err != nil {
			return nil, fmt.Errorf("read the in-cluster configuration: %w", err)
		}
	}
	// A deployment may size its own budget; only the unset default is raised.
	if config.QPS <= 0 {
		config.QPS = controlPlaneQPS
	}
	if config.Burst <= 0 {
		config.Burst = controlPlaneBurst
	}
	return config, nil
}

// previewKeyringClient builds the client that reads the preview key ring from
// the hosting cluster under this process's own ServiceAccount (KOSD-C-140).
// The managed-cluster kubeconfig is never used: an external control plane
// points it at another cluster, and a single-cluster installation runs under
// the hosting cluster's own ServiceAccount. When that identity is unavailable
// the ring stays unavailable (503) instead of borrowing another credential.
func previewKeyringClient() (kubernetes.Interface, error) {
	config, err := clusterConfig("")
	if err != nil {
		return nil, err
	}
	kube, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("build preview key ring client: %w", err)
	}
	return kube, nil
}

// installationCredentialSeams binds every control-plane credential path of one
// installation to the namespace it runs in: the channel credential store the
// notification write path saves through, the page read, and the private
// delivery entry's approvals, channel read and attempt ledger (KOSD-C-113,
// KOSD-C-114, KOSD-C-140).
type installationCredentialSeams struct {
	Store credential.ChannelStore
	Page  credential.SecretReader
	Entry *credential.Handler
}

// newInstallationCredentialSeams builds those seams over one installation
// namespace so a save, a page read and a delivery read cannot target different
// records.
func newInstallationCredentialSeams(namespace string, dynamicClient dynamic.Interface, kubeClient kubernetes.Interface, logger *slog.Logger) installationCredentialSeams {
	return installationCredentialSeams{
		Store: credential.ClusterCredentials{Kube: kubeClient, Namespace: namespace},
		Page:  installationSecrets(namespace, dynamicClient, kubeClient),
		Entry: &credential.Handler{
			Bindings: credential.ConfigMapBindings{Kube: kubeClient, Namespace: namespace},
			Channels: credential.ClusterChannels{Dynamic: dynamicClient, Kube: kubeClient, Namespace: namespace},
			Ledger:   credential.SecretLedger{Kube: kubeClient, Namespace: namespace},
			Log:      logger,
		},
	}
}

// newExternalCredentialSeams binds the control plane's credential operations
// to the dedicated managed-side credential-record client, while channel objects
// and the private entry's bindings stay on the general managed client.
func newExternalCredentialSeams(namespace string, dynamicClient dynamic.Interface, kubeClient kubernetes.Interface, recordsDir string, logger *slog.Logger) installationCredentialSeams {
	credentials := credential.NewExternalCredentials(recordsDir)
	credentials.Prime()
	channels := credential.ExternalChannels{Dynamic: dynamicClient, Credentials: credentials}
	return installationCredentialSeams{
		Store: credentials,
		Page:  credential.ExternalSecretSource{Channels: channels},
		Entry: &credential.Handler{
			Bindings: credential.ConfigMapBindings{Kube: kubeClient, Namespace: namespace},
			Channels: channels,
			Ledger:   credentials.Ledger(),
			Log:      logger,
		},
	}
}

// installationWindowVerificationSeams binds the private window token check to
// one installation namespace: its registration document, the current origin
// claims and the authoritative token table are all read in that scope
// (KOSD-C-131).
type installationWindowVerificationSeams struct {
	Entry *windowverification.Handler
}

// newInstallationWindowVerificationSeams builds the handler over one
// installation namespace. The installation identity is the only writer of the
// registration document; this handler only reads it per request.
func newInstallationWindowVerificationSeams(namespace string, kubeClient kubernetes.Interface, tokens apptoken.Verifier, logger *slog.Logger) installationWindowVerificationSeams {
	return installationWindowVerificationSeams{
		Entry: &windowverification.Handler{
			Bindings: windowverification.ConfigMapBindings{Kube: kubeClient, Namespace: namespace},
			Claims:   windowverification.ConfigMapClaims{Kube: kubeClient, Namespace: namespace},
			Tokens:   tokens,
			Log:      logger,
		},
	}
}

// installationSecrets binds the channel credential read to the installation
// namespace so a non-default installation sees its own Secret.
func installationSecrets(namespace string, dynamicClient dynamic.Interface, kubeClient kubernetes.Interface) credential.SecretSource {
	return credential.SecretSource{Channels: credential.ClusterChannels{
		Dynamic: dynamicClient, Kube: kubeClient, Namespace: namespace,
	}}
}

// installationPreviewRefs binds the preview key ring and installation identity
// to the installation namespace.
func installationPreviewRefs(namespace string, kubeClient kubernetes.Interface) *instance.PreviewRefs {
	return instance.NewPreviewRefs(
		instance.ClusterPreviewKeys{Kube: kubeClient, Namespace: namespace},
		namespace, nil)
}

// extensionWriterClient builds the executor client the production assembly uses
// for extension-class user writes (ADR-048). A configured executor whose caller
// token cannot be read stops the process: extension writes must not silently
// fall back to the control plane's own identity (KOSD-C-104).
func extensionWriterClient(options Options) (controlplane.ExtensionWriter, error) {
	if options.ExtensionWriterURL == "" {
		return nil, nil
	}
	// The caller token is read per request: a projected service-account token
	// rotates, and a deployment outside a pod has no token file until one is
	// mounted. A missing token makes extension writes unavailable, not the
	// process unavailable (KOSD-C-104).
	return &writeexec.Client{
		URL:             strings.TrimSuffix(options.ExtensionWriterURL, "/"),
		CallerTokenFile: options.ServiceAccountTokenFile,
		Session: func(ctx context.Context) (string, string, string, bool) {
			session, ok := identity.FromContext(ctx)
			if !ok {
				return "", "", "", false
			}
			token, ok := identity.TokenFromContext(ctx)
			if !ok {
				return "", "", "", false
			}
			return session.Username, string(session.Role), token, true
		},
	}, nil
}
