package extension

import (
	"context"
	"errors"
	"sort"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/state"
	"github.com/tsic404/kosd/pkg/windowrouting"
)

// Component phases the install pipeline writes (C-28). The seven values keep
// installed, ready, degraded, unavailable, incompatible, disabled and
// terminating states apart.
const (
	// PhaseInstalled is an installed component with no contribution declared,
	// so there is nothing to activate.
	PhaseInstalled = "Installed"
	// PhaseReady is a component whose declared contributions are active.
	PhaseReady = "Ready"
	// PhaseDegraded is a component with one or more failed contribution classes.
	PhaseDegraded = "Degraded"
	// PhaseUnavailable is a component that could not install or has an unmet
	// dependency.
	PhaseUnavailable = "Unavailable"
	// PhaseIncompatible is a component whose target framework version this
	// kernel does not serve (C-16).
	PhaseIncompatible = "Incompatible"
	// PhaseDisabled is a component whose contributions are withdrawn by its
	// disable request while its objects and data stay (C-28).
	PhaseDisabled = "Disabled"
	// PhaseTerminating is a component whose deletion is under way.
	PhaseTerminating = "Terminating"
)

// Condition types a component status carries.
const (
	ConditionPackageVerified     = "PackageVerified"
	ConditionFrameworkCompatible = "FrameworkCompatible"
	ConditionDependenciesMet     = "DependenciesMet"
	ConditionContributionsLoaded = "ContributionsLoaded"
	// ConditionDisableBlocked reports a disable request a dependent keeps from
	// taking effect (C-28).
	ConditionDisableBlocked = "DisableBlocked"
	// ConditionControllerReady reports whether the installation-managed backend
	// of this component's declared controllers is serving rounds (KOSD-C-110).
	ConditionControllerReady = "ControllerReady"
)

// Reasons a component condition or a blocked reconcile carries.
const (
	ReasonAdopted                = "Adopted"
	ReasonVerified               = "Verified"
	ReasonDigestMismatch         = "DigestMismatch"
	ReasonPackageMissing         = "PackageMissing"
	ReasonPackageUnavailable     = "PackageUnavailable"
	ReasonInstallationUnrecorded = "InstallationUnrecorded"
	// ReasonServedVersionUnavailable reports an installation whose served
	// version could not be confirmed before this pass judged its candidate.
	ReasonServedVersionUnavailable = "ServedVersionUnavailable"
	ReasonInvalidDeclaration       = "InvalidDeclaration"
	ReasonDuplicateIdentifier      = "DuplicateIdentifier"
	ReasonIncompatibleFramework    = "IncompatibleFramework"
	ReasonDependencyMissing        = "DependencyMissing"
	ReasonContributionFailed       = "ContributionFailed"
	ReasonLoaded                   = "Loaded"
	ReasonMet                      = "Met"
	ReasonDisabled                 = "Disabled"
	ReasonInstalled                = "Installed"
	ReasonTerminating              = "Terminating"
	// ReasonUnmanagedComponent reports a component the reconciler cannot install
	// because it carries no attribution marker (KOSD-C-02, KOSD-C-17).
	ReasonUnmanagedComponent = "UnmanagedComponent"
	ReasonDisableBlocked     = "DisableBlocked"
	// ControllerReady reasons (KOSD-C-110). Ready is the only True value; every
	// other reason names why the backend cannot serve, or why that cannot be
	// verified.
	ReasonControllerReady          = "Ready"
	ReasonControllerRuntimeMissing = "ControllerRuntimeMissing"
	ReasonControllerStarting       = "ControllerStarting"
	ReasonControllerUnsupported    = "ControllerUnsupported"
	ReasonControllerUnavailable    = "ControllerUnavailable"
	ReasonControllerStopping       = "ControllerStopping"
	ReasonControllerStopped        = "ControllerStopped"
	// ReasonControllerStopUnconfirmed reports a stopping controller whose stop
	// and revocation are not yet confirmed (KOSD-C-111). It is Unknown, never
	// an assumed stop.
	ReasonControllerStopUnconfirmed = "ControllerStopUnconfirmed"
	ReasonControllerUnobserved      = "ControllerUnobserved"
)

// Request is one install request read from a live system component (C-17).
type Request struct {
	// Name is the system component object's name.
	Name string
	// UID is the component object's identity. A reinstall creates a new object,
	// so it is the install instance an application token is bound to
	// (KOSD-C-75).
	UID string
	// Generation is the component's metadata generation.
	Generation int64
	// Created orders install requests; the earlier one keeps a contested
	// identifier (C-17).
	Created time.Time
	// IsAdopted marks a component taken over from existing infrastructure: it
	// installs no package and contributes nothing (C-17).
	IsAdopted bool
	// IsDisabled is the component's disable request (C-28).
	IsDisabled bool
	// WasDisabled is true when the stored status already recorded the disabled
	// phase, so this round keeps the contributions withdrawn instead of
	// treating the request as new (C-28).
	WasDisabled bool
	// IsTerminating marks a component whose deletion is under way (C-28).
	IsTerminating bool
	// Package is the fetched artifact; nil when the request names none.
	Package *Package
	// FetchError explains why the artifact could not be read.
	FetchError error
	// RecordError explains why this installation's inventory could not be
	// written. The kernel serves a component only once its record exists, so a
	// missing record never coexists with a served component (C-102).
	RecordError error
	// PreviousError explains why the version this component served before the
	// pass could not be confirmed (KOSD-C-73:19). Its inventory stays and the
	// candidate is not published while the confirmation is missing.
	PreviousError error
}

// ComponentResult is what the install pipeline concluded about one component.
type ComponentResult struct {
	Name string
	// UID is the SystemComponent identity this result was evaluated for; a
	// same-name rebuild is a different enablement (KOSD-C-127).
	UID        string
	Generation int64
	Identifier string
	Version    string
	// Digest is the verified package digest; empty when no package verified.
	Digest string
	// FrameworkVersion is the framework range the declaration targets; it is
	// reported, not judged here (C-18).
	FrameworkVersion string
	Phase            string
	Health           v1beta1.HealthState
	// HasVerifiedPackage reports that the digest and the declaration passed.
	HasVerifiedPackage bool
	// HasEvaluatedDependencies reports that the dependency fixpoint ran for
	// this component.
	HasEvaluatedDependencies bool
	// HasMetDependencies reports that every declared edge is satisfied.
	HasMetDependencies bool
	// Missing lists the unmet dependency edges.
	Missing []string
	// Incompatible lists the target framework versions this kernel does not
	// serve (C-16).
	Incompatible []string
	// DisableBlockedBy lists the components that keep a disable request from
	// taking effect (C-28).
	DisableBlockedBy []string
	// Problems lists the contribution classes that did not load.
	Problems []ClassProblem
	// Contributions is what this component actually activated.
	Contributions Contributions
	// Retention is the declared fate of each withdrawn contribution's data
	// (C-18, C-29).
	Retention []Retention
	// Dependencies are the edges the declaration named. The install pass
	// registers them, so a later unreadable package still answers the
	// dependency scan (C-28, C-102).
	Dependencies Dependencies
	// Permissions are the read scopes and object writer sets the served
	// declaration registered (C-18, C-59, C-85).
	Permissions []Permission
	// Reason and Message explain a phase other than Ready.
	Reason  string
	Message string
	// ControllerReady is the readiness the installer computed for this
	// component's declared controllers (KOSD-C-110); nil leaves the stored
	// condition untouched.
	ControllerReady *metav1.Condition
	// preserved is the complete served inventory this pass keeps in storage
	// when it only filters the public projection of a restored version
	// (KOSD-C-73:19, KOSD-C-102). It is nil when the round serves a new
	// declaration.
	preserved *Registered
}

// Assessment is the outcome of one install evaluation over every live
// component.
type Assessment struct {
	Components []ComponentResult
	Registry   *Registry
	// DeclaredObjectClasses are the classes of every component whose package
	// loaded, including disabled, terminating and dependency-blocked ones.
	// Their objects are still stored, so the control plane needs read access
	// for cleanup and retention even while no class is served (KOSD-C-19,
	// KOSD-C-29).
	DeclaredObjectClasses []ObjectClass
}

// Evaluate applies the extension rules to the install requests against the
// kernel's own framework versions (C-16, C-28).
func Evaluate(requests []Request) Assessment {
	return EvaluateWith(requests, SupportedFrameworks())
}

// EvaluateWith applies the extension rules to the install requests: package
// digest, framework compatibility, one version per identifier, disable,
// deletion, the dependency fixpoint and class by class loading (C-16, C-17,
// C-18, C-28). It touches no cluster.
func EvaluateWith(requests []Request, frameworks []string) Assessment {
	return EvaluateWithOptions(context.Background(), requests, frameworks, nil, EvaluationOptions{})
}

// EvaluateHeld evaluates the install requests with the registered contribution
// inventory of components the gate still holds without a readable declaration
// (C-102). A held component keeps serving the classes, pages, settings,
// capabilities and controllers its last readable declaration registered; only
// its own package is unavailable. A nil or empty inventory evaluates every
// component from its package.
func EvaluateHeld(requests []Request, frameworks []string, held map[string]Loaded) Assessment {
	return EvaluateWithOptions(context.Background(), requests, frameworks, held, EvaluationOptions{})
}

// EvaluationOptions carries the deployment facts the install evaluation needs
// besides the requests.
type EvaluationOptions struct {
	// ConsoleOrigin is the validated KOSD_CONSOLE_ORIGIN of this deployment; an
	// empty value means unconfigured and no App contribution activates
	// (KOSD-C-130).
	ConsoleOrigin string
	// EnforceAppOrigins applies the KOSD-C-130 activation and uniqueness rules.
	// Evaluation without a deployment (package tests and install preflights)
	// keeps the earlier declaration-only projection.
	EnforceAppOrigins bool
	// Claims is the authoritative origin claim registry (KOSD-C-130). When set,
	// App contributions are reconciled against it with CAS before activation,
	// and a registry that cannot be read activates no App contribution.
	Claims windowrouting.ClaimStore
	// Previous maps each component name to the contribution inventory its last
	// served version registered (KOSD-C-102). A candidate whose App
	// declaration fails leaves that active version in service instead of
	// publishing the candidate (KOSD-C-73:19).
	Previous map[string]Registered
	// PreviousUnconfirmed describes the components whose served inventory could
	// not be recovered this pass. A candidate whose App declaration fails
	// cannot restore the unknown version: the component stays out of service,
	// its inventory and claims stay untouched, and the next pass retries
	// instead of writing defaults (KOSD-C-73:19, KOSD-C-102).
	// No candidate may be published over an unconfirmed served version, whether
	// its declaration is valid or it collides on an origin or claim: the pass
	// cannot prove what it would replace (KOSD-C-73:19, KOSD-C-130).
	PreviousUnconfirmed map[string]error
}

// EvaluateWithOptions evaluates the install requests with the deployment facts
// KOSD-C-130 adds to the install rules.
func EvaluateWithOptions(ctx context.Context, requests []Request, frameworks []string, held map[string]Loaded, options EvaluationOptions) Assessment {
	ordered := append([]Request(nil), requests...)
	sort.SliceStable(ordered, func(left, right int) bool {
		if !ordered[left].Created.Equal(ordered[right].Created) {
			return ordered[left].Created.Before(ordered[right].Created)
		}
		return ordered[left].Name < ordered[right].Name
	})

	outcomes := make(map[string]*ComponentResult, len(ordered))
	order := make([]string, 0, len(ordered))
	candidates := make([]candidate, 0, len(ordered))
	identifiers := map[string]string{}
	failedUpgrades := make(map[string]*upgradeFailure)
	diagnosticVersions := make(map[string]string)
	rolledBack := make(map[string]bool)
	// A component whose served version could not be confirmed this pass is not
	// disabled or withdrawn: its existing origin claims stay reserved as
	// ownership instead of being retired or handed to a competitor
	// (KOSD-C-73:19, KOSD-C-130).
	hold := make(map[string]bool)
	for _, request := range ordered {
		// A withdrawal publishes no candidate, so it needs no served-version
		// fact and leaves the inventory and claims on their normal path.
		if request.IsDisabled || request.IsTerminating || request.UID == "" {
			continue
		}
		_, unconfirmed := options.PreviousUnconfirmed[request.Name]
		if request.PreviousError == nil && !unconfirmed {
			continue
		}
		hold[request.UID] = true
	}
	// servedRejected names the applications of a restored served version that
	// no longer comply with the current permission rules: they must neither
	// start a window nor have their existing claim revoked (KOSD-C-73, KOSD-C-75).
	servedRejected := make(map[string]bool)

	for _, request := range ordered {
		result := &ComponentResult{Name: request.Name, UID: request.UID, Generation: request.Generation}
		outcomes[request.Name] = result
		order = append(order, request.Name)
		if request.IsAdopted {
			result.Phase = PhaseReady
			result.Health = v1beta1.HealthStateHealthy
			result.Reason = ReasonAdopted
			result.Message = "已接管组件不安装包，也不贡献对象类、页面或控制器"
			continue
		}
		if loaded, heldDeclaration := held[request.Name]; heldDeclaration {
			// The package is unreadable, but the kernel registered these
			// contributions while the declaration was readable. They stay in
			// service until the release withdraws them (C-102).
			result.Identifier = loaded.Identifier
			result.Version = loaded.Version
			result.FrameworkVersion = loaded.FrameworkVersion
			result.Dependencies = loaded.Dependencies
			result.Permissions = append([]Permission(nil), loaded.Permissions...)
			if owner, taken := identifiers[loaded.Identifier]; taken {
				unavailable(result, ReasonDuplicateIdentifier, "标识 "+loaded.Identifier+" 已由组件 "+owner+" 安装")
				continue
			}
			identifiers[loaded.Identifier] = request.Name
			candidates = append(candidates, candidate{
				name: request.Name, uid: request.UID, loaded: loaded,
				isDisabled: request.IsDisabled, wasDisabled: request.WasDisabled,
				isTerminating: true,
			})
			continue
		}
		if request.FetchError != nil {
			unavailable(result, ReasonPackageUnavailable, "扩展包不可读取："+request.FetchError.Error())
			continue
		}
		if request.RecordError != nil {
			// The kernel serves an installation only after recording it, so an
			// unwritable inventory keeps the component out of service instead of
			// letting it act without a record (C-102). The next pass retries.
			unavailable(result, ReasonInstallationUnrecorded, "安装事实无法登记，组件本轮不生效："+request.RecordError.Error())
			continue
		}
		if request.PreviousError != nil {
			// Without the served version the pass cannot tell an upgrade from
			// a first install, so the component stays out of service and its
			// inventory is kept instead of being replaced by the candidate
			// (KOSD-C-73:19, KOSD-C-102).
			unavailable(result, ReasonServedVersionUnavailable, "已服务版本无法确认，组件本轮不生效："+request.PreviousError.Error())
			continue
		}
		if request.Package == nil || request.Package.Reference == "" {
			unavailable(result, ReasonPackageMissing, "组件没有声明扩展包")
			continue
		}
		artifact, err := request.Package.Verify()
		var appFailure *appFieldError
		if err != nil {
			if !errors.As(err, &appFailure) {
				reason := ReasonDigestMismatch
				if errors.Is(err, ErrDeclaration) {
					reason = ReasonInvalidDeclaration
				}
				unavailable(result, reason, err.Error())
				continue
			}
			artifact = Artifact{
				Declaration: appFailure.declaration,
				Assets:      appFailure.assets,
				Digest:      appFailure.digest,
			}
		}
		result.HasVerifiedPackage = true
		result.Digest = artifact.Digest
		var loaded Loaded
		if appFailure != nil {
			loaded, err = appFailure.loaded()
		} else {
			loaded, err = artifact.Declaration.Load()
		}
		if err != nil {
			unavailable(result, ReasonInvalidDeclaration, err.Error())
			continue
		}
		// An application whose icon names a package asset the package does not
		// carry cannot be loaded from this package (KOSD-C-73).
		if apps, appProblems := carriedApps(loaded.Contributions.Apps, artifact.Assets); len(appProblems) > 0 {
			loaded.Contributions.Apps = apps
			loaded.Problems = append(loaded.Problems, ClassProblem{Class: ClassApps, Items: appProblems})
		}
		result.Identifier = loaded.Identifier
		result.Version = loaded.Version
		result.FrameworkVersion = loaded.FrameworkVersion
		result.Dependencies = loaded.Dependencies
		result.Permissions = append([]Permission(nil), loaded.Permissions...)
		diagnosticVersions[request.Name] = loaded.Version
		// The role set raises the floor above what the served-versions
		// intersection alone says, so it is judged first and again even when the
		// range already overlaps this kernel (KOSD-C-16, KOSD-C-28).
		if loaded.UsesRequiredRoles {
			if ok, problem := compatiblePageActions(loaded.FrameworkVersion); !ok {
				incompatibleFramework(result, []string{problem})
				continue
			}
		}
		// The two framework 1.3 fields raise the floor above what the
		// served-versions intersection alone says. A package that carries either
		// must not admit a version below 1.3, even when the running kernel serves
		// 1.3 (KOSD-C-16).
		if loaded.UsesSharedClassDelete || loaded.UsesMatchTargetUID {
			if ok, problem := compatibleSharedClassDelete(loaded.FrameworkVersion); !ok {
				incompatibleFramework(result, []string{problem})
				continue
			}
		}
		if ok, incompatible := compatibleFramework(loaded.FrameworkVersion, frameworks); !ok {
			incompatibleFramework(result, incompatible)
			continue
		}
		// A candidate whose App declaration failed cannot replace an active
		// version: keep serving the version the inventory registered while the
		// component reports the candidate's failure (KOSD-C-73:19, KOSD-C-130).
		if hasAppProblems(loaded.Problems) {
			if previous, active := options.Previous[request.Name]; active && previous.ServedFacts() && previous.Identifier != "" {
				restored, historical, rejected := servedLoaded(previous)
				for _, appID := range rejected {
					servedRejected[request.UID+"|"+appID] = true
				}
				failedUpgrades[request.Name] = &upgradeFailure{
					problems: mergeClassProblems(append([]ClassProblem(nil), loaded.Problems...), historical),
				}
				loaded = restored
				result.Digest = previous.Digest
				result.Identifier = loaded.Identifier
				result.Version = loaded.Version
				result.FrameworkVersion = loaded.FrameworkVersion
				result.Dependencies = loaded.Dependencies
				result.Permissions = append([]Permission(nil), loaded.Permissions...)
				rolledBack[request.Name] = true
				preserved := previous
				result.preserved = &preserved
			} else if reason, unconfirmed := options.PreviousUnconfirmed[request.Name]; unconfirmed {
				hold[request.UID] = true
				unavailable(result, ReasonServedVersionUnavailable, unconfirmedMessage(loaded.Version, loaded.Problems, reason))
				continue
			}
		}
		if owner, taken := identifiers[loaded.Identifier]; taken {
			unavailable(result, ReasonDuplicateIdentifier, "标识 "+loaded.Identifier+" 已由组件 "+owner+" 安装")
			continue
		}
		identifiers[loaded.Identifier] = request.Name
		candidates = append(candidates, candidate{
			name:          request.Name,
			uid:           request.UID,
			loaded:        loaded,
			digest:        result.Digest,
			isDisabled:    request.IsDisabled,
			wasDisabled:   request.WasDisabled,
			isTerminating: request.IsTerminating,
		})
	}
	for name := range failedUpgrades {
		rolledBack[name] = true
	}
	var (
		active       []activated
		pending      []candidate
		disabled     []candidate
		registry     *Registry
		effective    map[string]Contributions
		conflicts    map[string][]ClassProblem
		rejectedApps map[string]bool
	)
	rollbackCandidate := func(name string, problems []ClassProblem) {
		previous := options.Previous[name]
		loaded, historical, rejected := servedLoaded(previous)
		for _, appID := range rejected {
			servedRejected[outcomes[name].UID+"|"+appID] = true
		}
		for index := range candidates {
			if candidates[index].name != name {
				continue
			}
			candidates[index].loaded = loaded
			candidates[index].digest = previous.Digest
			break
		}
		result := outcomes[name]
		result.Identifier = loaded.Identifier
		result.Version = loaded.Version
		result.FrameworkVersion = loaded.FrameworkVersion
		result.Dependencies = loaded.Dependencies
		result.Permissions = append([]Permission(nil), loaded.Permissions...)
		result.Digest = previous.Digest
		failedUpgrades[name] = &upgradeFailure{problems: mergeClassProblems(mergeClassProblems(nil, problems), historical)}
		rolledBack[name] = true
		preserved := previous
		outcomes[name].preserved = &preserved
	}
	for {
		// A disable request takes effect only when no component that still runs
		// depends on the component (C-28). Coverage comes from the components
		// that stay active, never from the ones being disabled or blocked by
		// their own dependencies; blocked requests join the running set, so the
		// outcome is a fixpoint rather than a decision read off the pre-disable
		// candidates.
		running := make([]candidate, 0, len(candidates))
		requested := make([]candidate, 0)
		keptDisabled := make([]candidate, 0)
		for _, component := range candidates {
			switch {
			case component.isDisabled && component.wasDisabled:
				// The disable already took effect; it is not a new request and
				// its withdrawn contributions cover nothing.
				keptDisabled = append(keptDisabled, component)
			case component.isDisabled:
				requested = append(requested, component)
			default:
				running = append(running, component)
			}
		}
		blocked, requestedDisabled := resolveDisables(requested, running)
		disabled = append(requestedDisabled, keptDisabled...)
		enabled := append(running, blocked...)
		active, pending = activate(enabled)

		registry, effective, conflicts = buildRegistry(active)
		registry.appOrigins, registry.appBackendOrigins, registry.appInstances, rejectedApps = applyAppOrigins(active, effective, conflicts, options.ConsoleOrigin, options.EnforceAppOrigins, options.Previous)
		for key := range servedRejected {
			rejectedApps[key] = true
		}
		originProblems := appOriginConflicts(conflicts)
		toRollBack := make(map[string]bool)
		blockUnconfirmed := make(map[string]bool)
		for _, component := range active {
			name := component.name
			if rolledBack[name] || len(originProblems[name]) == 0 {
				continue
			}
			if previous, served := options.Previous[name]; served && previous.ServedFacts() && previous.Identifier != "" {
				toRollBack[name] = true
				continue
			}
			if reason, unconfirmed := options.PreviousUnconfirmed[name]; unconfirmed {
				// The served version cannot be restored, so the conflicting
				// candidate may publish nothing and keeps the standing record
				// and claims for the next retry (KOSD-C-73:19, KOSD-C-102).
				hold[component.uid] = true
				unavailable(outcomes[name], ReasonServedVersionUnavailable, unconfirmedMessage(component.loaded.Version, originProblems[name], reason))
				blockUnconfirmed[name] = true
			}
		}
		if len(toRollBack) > 0 || len(blockUnconfirmed) > 0 {
			// An App that fails origin admission rejects the whole upgrade: keep
			// the previously served version and publish none of the candidate's
			// contributions or claims (KOSD-C-73:19, KOSD-C-130).
			for name := range toRollBack {
				rollbackCandidate(name, originProblems[name])
			}
			if len(blockUnconfirmed) > 0 {
				dropped := candidates[:0]
				for _, component := range candidates {
					if blockUnconfirmed[component.name] {
						continue
					}
					dropped = append(dropped, component)
				}
				candidates = dropped
			}
			continue
		}
		if options.EnforceAppOrigins && options.Claims != nil {
			// A component with a previously served snapshot is admitted as a
			// whole: the authoritative snapshot either accepts every one of its
			// applications or the whole upgrade rolls back before any claim is
			// written (KOSD-C-130).
			atomic := make(map[string]bool)
			for _, component := range active {
				if rolledBack[component.name] {
					continue
				}
				previous, served := options.Previous[component.name]
				if served && previous.ServedFacts() && previous.Identifier != "" {
					atomic[component.uid] = true
					continue
				}
				if _, unconfirmed := options.PreviousUnconfirmed[component.name]; unconfirmed {
					// An unconfirmed served version has no snapshot to roll
					// back to, so any authoritative refusal withholds the
					// whole candidate before a partial claim can commit
					// (KOSD-C-73:19, KOSD-C-130).
					atomic[component.uid] = true
				}
			}
			origins, backends, instances, withheld, claimErr := reconcileAppClaims(
				ctx, options.Claims, active, effective, conflicts,
				registry.appOrigins, registry.appBackendOrigins, registry.appInstances, rejectedApps, atomic, hold,
			)
			switch {
			case claimErr != nil:
				claimProblems := claimFailureProblems(active, effective, claimErr)
				var claimRollback []string
				blockedUnconfirmed := make(map[string]bool)
				for _, component := range active {
					name := component.name
					if rolledBack[name] || len(claimProblems[name]) == 0 {
						continue
					}
					previous, served := options.Previous[name]
					if served && previous.ServedFacts() && previous.Identifier != "" {
						claimRollback = append(claimRollback, name)
						continue
					}
					if reason, unconfirmed := options.PreviousUnconfirmed[name]; unconfirmed {
						hold[component.uid] = true
						problems := append(append([]ClassProblem(nil), component.loaded.Problems...), ClassProblem{Class: ClassApps, Items: claimProblems[name]})
						unavailable(outcomes[name], ReasonServedVersionUnavailable, unconfirmedMessage(component.loaded.Version, problems, reason))
						blockedUnconfirmed[name] = true
					}
				}
				if len(claimRollback) > 0 || len(blockedUnconfirmed) > 0 {
					for _, name := range claimRollback {
						rollbackCandidate(name, []ClassProblem{{Class: ClassApps, Items: claimProblems[name]}})
					}
					if len(blockedUnconfirmed) > 0 {
						dropped := candidates[:0]
						for _, component := range candidates {
							if blockedUnconfirmed[component.name] {
								continue
							}
							dropped = append(dropped, component)
						}
						candidates = dropped
					}
					continue
				}
				// This round could not read or commit the registry. New
				// admission is closed, but a previously served version keeps
				// the snapshot it recorded: the trimmed projection is not a
				// served fact and must not overwrite its inventory
				// (KOSD-C-130).
				for _, component := range active {
					name := component.name
					items := claimProblems[name]
					if len(items) == 0 {
						continue
					}
					if rolledBack[name] {
						// The candidate was already rolled back above; the
						// applications of the served version it restored stay
						// registered and in service.
						continue
					}
					conflicts[name] = append(conflicts[name], ClassProblem{Class: ClassApps, Items: items})
					for _, app := range append([]App(nil), effective[name].Apps...) {
						dropApp(effective, name, app.ID)
					}
				}
				registry.appOrigins, registry.appBackendOrigins, registry.appInstances, _ = applyAppOrigins(active, effective, conflicts, "", false, nil)
			case len(withheld) > 0:
				blockedUnconfirmed := make(map[string]bool)
				for _, component := range active {
					if !withheld[component.name] {
						continue
					}
					if reason, unconfirmed := options.PreviousUnconfirmed[component.name]; unconfirmed {
						hold[component.uid] = true
						unavailable(outcomes[component.name], ReasonServedVersionUnavailable, unconfirmedMessage(component.loaded.Version, conflicts[component.name], reason))
						blockedUnconfirmed[component.name] = true
						continue
					}
					rollbackCandidate(component.name, conflicts[component.name])
				}
				if len(blockedUnconfirmed) > 0 {
					dropped := candidates[:0]
					for _, component := range candidates {
						if blockedUnconfirmed[component.name] {
							continue
						}
						dropped = append(dropped, component)
					}
					candidates = dropped
				}
				continue
			default:
				registry.appOrigins, registry.appBackendOrigins, registry.appInstances = origins, backends, instances
			}
		}
		break
	}
	declared := make([]ObjectClass, 0, len(candidates))
	for _, component := range candidates {
		declared = append(declared, component.loaded.Contributions.ObjectClasses...)
	}
	for _, component := range disabled {
		result := outcomes[component.name]
		result.Phase = PhaseDisabled
		result.Health = v1beta1.HealthStateUnavailable
		result.Reason = ReasonDisabled
		result.Message = "组件已停用，声明的贡献已撤除，对象与数据保留"
	}
	for _, inactive := range pending {
		result := outcomes[inactive.name]
		result.HasEvaluatedDependencies = true
		result.Missing = catalogueFor(active).missingDependencies(inactive.loaded.Dependencies)
		unavailable(result, ReasonDependencyMissing, "依赖未满足："+strings.Join(result.Missing, "; "))
	}
	for _, component := range active {
		result := outcomes[component.name]
		result.HasEvaluatedDependencies = true
		result.HasMetDependencies = true
		result.Contributions = effective[component.name]
		result.Retention = component.loaded.Retention
		result.DisableBlockedBy = component.disableBlockedBy
		if failure := failedUpgrades[component.name]; failure != nil {
			result.Problems = mergeClassProblems(append([]ClassProblem(nil), failure.problems...), conflicts[component.name])
		} else {
			result.Problems = append(append([]ClassProblem(nil), component.loaded.Problems...), conflicts[component.name]...)
		}
		result.Problems = nameAppArtifactVersion(diagnosticVersions[component.name], result.Problems)
		if len(result.Problems) > 0 {
			result.Phase = PhaseDegraded
			result.Health = v1beta1.HealthStateDegraded
			result.Reason = ReasonContributionFailed
			result.Message = problemMessage(result.Problems)
			continue
		}
		result.Health = v1beta1.HealthStateHealthy
		if !hasContribution(result.Contributions) {
			result.Phase = PhaseInstalled
			result.Reason = ReasonInstalled
			result.Message = "组件已安装，未声明可激活的贡献"
			continue
		}
		result.Phase = PhaseReady
		result.Message = "声明的贡献已全部生效"
	}

	// A held deletion stays terminating while its dependents keep it installed:
	// the gate releases an unblocked deletion in the same pass, so a terminating
	// component here is one a dependent still holds open (C-28, C-29).
	for _, request := range ordered {
		if !request.IsTerminating {
			continue
		}
		result := outcomes[request.Name]
		result.Phase = PhaseTerminating
		result.Reason = ReasonTerminating
		result.Message = "组件正在卸载，依赖解除前声明的贡献保持生效"
	}
	// The application projection carries the final phase, so it is built after
	// the terminating components have been marked (C-28, KOSD-C-73).
	registry.apps = installedApps(active, effective, outcomes)
	results := make([]ComponentResult, 0, len(order))
	for _, name := range order {
		results = append(results, *outcomes[name])
	}
	return Assessment{Components: results, Registry: registry, DeclaredObjectClasses: declared}
}

// resolveDisables decides which disable requests take effect. A request is
// blocked while a component that still runs depends on its contribution; the
// coverage test reads only the active set, so a component that is disabled or
// unable to run never counts as a substitute (C-28). Blocked components join
// the running set and the pass repeats until no further request is blocked.
func resolveDisables(requested, running []candidate) (blocked, disabled []candidate) {
	remaining := append([]candidate(nil), requested...)
	for {
		current := append(append([]candidate(nil), running...), blocked...)
		active, _ := activate(current)
		changed := false
		nextRemaining := make([]candidate, 0, len(remaining))
		for _, target := range remaining {
			dependents := dependentsOnActive(target, current, active)
			if len(dependents) == 0 {
				nextRemaining = append(nextRemaining, target)
				continue
			}
			target.disableBlockedBy = dependents
			blocked = append(blocked, target)
			changed = true
		}
		remaining = nextRemaining
		if !changed {
			return blocked, remaining
		}
	}
}

// dependentsOnActive lists the components that still depend on the target when
// the current active set is in service. A component edge always counts; a
// capability edge counts while no active component serves it (C-28).
func dependentsOnActive(target candidate, current []candidate, active []activated) []string {
	available := catalogueFor(active)
	dependents := make([]string, 0)
	for _, other := range current {
		if other.name == target.name {
			continue
		}
		if hasComponentEdge(target, other) {
			dependents = append(dependents, other.loaded.Identifier)
			continue
		}
		for _, requirement := range other.loaded.Dependencies.Capabilities {
			if !contributesCapability(target.loaded, requirement) {
				continue
			}
			if requirementServed(available, requirement) {
				continue
			}
			dependents = append(dependents, other.loaded.Identifier)
			break
		}
	}
	sort.Strings(dependents)
	return dedupeStrings(dependents)
}

// requirementServed reports whether the active catalogue satisfies one
// capability requirement.
func requirementServed(available catalogue, requirement CapabilityRequirement) bool {
	constraint, err := ParseConstraint(requirement.Versions)
	return err == nil && available.hasCapability(requirement.Name, constraint)
}

// dedupeStrings drops repeats from a sorted list.
func dedupeStrings(items []string) []string {
	kept := items[:0]
	for _, item := range items {
		if len(kept) > 0 && kept[len(kept)-1] == item {
			continue
		}
		kept = append(kept, item)
	}
	return kept
}

// hasComponentEdge reports whether the other component requires the target's
// identifier at the target's version.
func hasComponentEdge(target, other candidate) bool {
	for _, requirement := range other.loaded.Dependencies.Components {
		if requirement.Identifier != target.loaded.Identifier {
			continue
		}
		constraint, err := ParseConstraint(requirement.Versions)
		if err == nil && constraint.Allows(target.loaded.Version) {
			return true
		}
	}
	return false
}

// contributesCapability reports whether one declaration serves a requirement.
func contributesCapability(loaded Loaded, requirement CapabilityRequirement) bool {
	constraint, err := ParseConstraint(requirement.Versions)
	if err != nil {
		return false
	}
	for _, capability := range loaded.Contributions.Capabilities.Items {
		if capability.Name == requirement.Name && constraint.Allows(capability.Version) {
			return true
		}
	}
	return false
}

// hasContribution reports whether one loaded declaration declares any
// contribution at all. An extension that declares none is installed and
// registered for dependency protection (C-17), which is PhaseInstalled.
func hasContribution(contributions Contributions) bool {
	return len(contributions.ObjectClasses) > 0 ||
		len(contributions.Controllers) > 0 ||
		len(contributions.Capabilities.Items) > 0 ||
		len(contributions.Capabilities.StorageClasses) > 0 ||
		len(contributions.Capabilities.SelfReported) > 0 ||
		len(contributions.Pages) > 0 ||
		len(contributions.Settings) > 0 ||
		len(contributions.CatalogueSources) > 0 ||
		len(contributions.DiscoveryAdapters) > 0 ||
		len(contributions.DiagnosticAdapters) > 0 ||
		len(contributions.Preferences) > 0 ||
		len(contributions.Apps) > 0
}

// candidate is a request whose package and declaration are usable.
type candidate struct {
	name             string
	uid              string
	loaded           Loaded
	isDisabled       bool
	wasDisabled      bool
	isTerminating    bool
	disableBlockedBy []string
	digest           string
}

// upgradeFailure is a candidate declaration that cannot replace the previously
// active version (KOSD-C-73:19). The component keeps serving the previous
// version's contributions while its status reports the candidate's failure.
type upgradeFailure struct {
	problems []ClassProblem
}

// hasAppProblems reports whether a candidate declaration failed its App class.
func hasAppProblems(problems []ClassProblem) bool {
	for _, problem := range problems {
		if problem.Class == ClassApps && len(problem.Items) > 0 {
			return true
		}
	}
	return false
}

// servedLoaded projects the previously served inventory and judges its
// applications under the same wire-name rules a current declaration goes
// through (KOSD-C-73, KOSD-C-75). An application that no longer complies is
// not started and is reported as a served-version problem beside the candidate
// failure; the remaining contributions still serve, and the rejected app IDs
// name the ownership claims that must stay reserved.
func servedLoaded(previous Registered) (Loaded, []ClassProblem, []string) {
	loaded := previous.Loaded()
	apps, problems := loadApps(loaded.Contributions.Apps)
	if len(problems) == 0 {
		return loaded, nil, nil
	}
	kept := make(map[string]bool, len(apps))
	for _, app := range apps {
		kept[app.ID] = true
	}
	rejected := make([]string, 0)
	for _, app := range loaded.Contributions.Apps {
		if kept[app.ID] {
			continue
		}
		rejected = append(rejected, app.ID)
	}
	sort.Strings(rejected)
	loaded.Contributions.Apps = apps
	return loaded, []ClassProblem{{Class: ClassApps, Items: where("served version", problems)}}, rejected
}

// nameAppArtifactVersion names the candidate artifact version in every App
// class problem so the diagnostic points at the failed version as well as the
// entry and field (KOSD-C-73:18, :19).
func nameAppArtifactVersion(version string, problems []ClassProblem) []ClassProblem {
	if version == "" {
		return problems
	}
	named := make([]ClassProblem, len(problems))
	for index, problem := range problems {
		if problem.Class != ClassApps || len(problem.Items) == 0 {
			named[index] = problem
			continue
		}
		items := make([]string, 0, len(problem.Items))
		for _, item := range problem.Items {
			items = append(items, "artifact "+version+": "+item)
		}
		named[index] = ClassProblem{Class: problem.Class, Items: items}
	}
	return named
}

// activate runs the dependency fixpoint: a component joins the active set only
// when every edge is met by the baseline or by a component already active
// (C-28). Everything left over is unavailable, never partially active.
func activate(candidates []candidate) ([]activated, []candidate) {
	active := make([]activated, 0, len(candidates))
	pending := append([]candidate(nil), candidates...)
	for {
		available := catalogueFor(active)
		var remaining []candidate
		for _, component := range pending {
			if len(available.missingDependencies(component.loaded.Dependencies)) > 0 {
				remaining = append(remaining, component)
				continue
			}
			active = append(active, activated{name: component.name, uid: component.uid, digest: component.digest, loaded: component.loaded, disableBlockedBy: component.disableBlockedBy})
		}
		if len(remaining) == len(pending) {
			return active, remaining
		}
		pending = remaining
	}
}

// incompatibleFramework records a declaration this kernel cannot activate: the
// component reports the supplied diagnosis and activates no contribution
// (KOSD-C-16).
func incompatibleFramework(result *ComponentResult, incompatible []string) {
	result.Incompatible = incompatible
	result.Phase = PhaseIncompatible
	result.Health = v1beta1.HealthStateUnavailable
	result.Reason = ReasonIncompatibleFramework
	result.Message = frameworkMessage(incompatible)
}

// unavailable marks a result that cannot contribute anything.
func unavailable(result *ComponentResult, reason, message string) {
	result.Phase = PhaseUnavailable
	result.Health = v1beta1.HealthStateUnavailable
	result.Reason = reason
	result.Message = message
}

// problemMessage renders the failed classes of one component.
func problemMessage(problems []ClassProblem) string {
	parts := make([]string, 0, len(problems))
	for _, problem := range problems {
		parts = append(parts, problem.Class+": "+strings.Join(problem.Items, ", "))
	}
	return "贡献类未生效：" + strings.Join(parts, "; ")
}

// unconfirmedMessage explains a candidate the pass cannot publish because the
// version it would replace could not be confirmed (KOSD-C-73:19). The next
// pass retries the recovery instead of writing defaults.
func unconfirmedMessage(version string, problems []ClassProblem, reason error) string {
	message := "已服务版本无法确认，本轮不发布候选贡献（下轮重试）：" + reason.Error()
	if len(problems) == 0 {
		return message
	}
	candidate := "候选 " + version + " 失败：" + problemMessage(problems)
	return candidate + "；" + message
}

// StatusFor renders the component status of one result. existing keeps the
// transition times of unchanged conditions, so repeating an install over an
// unchanged state writes nothing (C-06, C-07).
func StatusFor(result ComponentResult, existing []metav1.Condition) v1beta1.ObjectStatus {
	conditions := append([]metav1.Condition(nil), existing...)
	conditions = withoutCondition(conditions, ConditionDisableBlocked)
	conditions = withoutCondition(conditions, ConditionFrameworkCompatible)
	switch result.Phase {
	case PhaseReady, PhaseInstalled, PhaseDisabled:
		// The ready, installed and disabled desired states are all applied;
		// the phase says which one it is.
		conditions = state.Set(conditions, state.Applied(result.Generation, result.Message))
	default:
		conditions = state.Set(conditions, state.Blocked(result.Generation, result.Reason, result.Message))
	}
	if result.Reason != ReasonAdopted {
		conditions = state.Set(conditions, state.Condition(
			ConditionPackageVerified, conditionStatus(result.HasVerifiedPackage), result.Generation,
			packageReason(result), result.Message,
		))
		if strings.TrimSpace(result.FrameworkVersion) != "" || result.Phase == PhaseIncompatible {
			conditions = state.Set(conditions, state.Condition(
				ConditionFrameworkCompatible, conditionStatus(len(result.Incompatible) == 0), result.Generation,
				frameworkReason(result), frameworkMessageInStatus(result),
			))
		}
		if result.HasVerifiedPackage && result.HasEvaluatedDependencies {
			conditions = state.Set(conditions, state.Condition(
				ConditionDependenciesMet, conditionStatus(result.HasMetDependencies), result.Generation,
				dependencyReason(result), dependencyMessage(result),
			))
			conditions = state.Set(conditions, state.Condition(
				ConditionContributionsLoaded, conditionStatus(contributionsLoaded(result)), result.Generation,
				contributionReason(result), contributionMessage(result),
			))
		} else if result.Phase == PhaseDisabled || result.Phase == PhaseTerminating || result.Phase == PhaseIncompatible {
			conditions = state.Set(conditions, state.Condition(
				ConditionContributionsLoaded, metav1.ConditionFalse, result.Generation,
				result.Reason, result.Message,
			))
		}
	}
	if len(result.DisableBlockedBy) > 0 {
		conditions = state.Set(conditions, state.Condition(
			ConditionDisableBlocked, metav1.ConditionTrue, result.Generation, ReasonDisableBlocked,
			"停用被依赖阻塞：依赖者 "+strings.Join(result.DisableBlockedBy, ", "),
		))
	}
	if result.ControllerReady != nil {
		ready := *result.ControllerReady
		ready.Type = ConditionControllerReady
		ready.ObservedGeneration = result.Generation
		conditions = state.Set(conditions, ready)
	} else if len(result.Contributions.Controllers) == 0 {
		// A component that declares no controller keeps no stale readiness.
		conditions = withoutCondition(conditions, ConditionControllerReady)
	}
	return v1beta1.ObjectStatus{
		Phase:      result.Phase,
		Health:     v1beta1.Health{State: result.Health},
		Conditions: conditions,
	}
}

// withoutCondition drops one condition type from a list.
func withoutCondition(conditions []metav1.Condition, conditionType string) []metav1.Condition {
	kept := make([]metav1.Condition, 0, len(conditions))
	for _, condition := range conditions {
		if condition.Type == conditionType {
			continue
		}
		kept = append(kept, condition)
	}
	return kept
}

// contributionsLoaded reports whether every declared contribution class is
// active in this result.
func contributionsLoaded(result ComponentResult) bool {
	switch result.Phase {
	case PhaseReady, PhaseInstalled, PhaseTerminating:
		return result.HasMetDependencies && len(result.Problems) == 0
	default:
		return false
	}
}

// conditionStatus maps a boolean to the condition value.
func conditionStatus(holds bool) metav1.ConditionStatus {
	if holds {
		return metav1.ConditionTrue
	}
	return metav1.ConditionFalse
}

// packageReason names why a package did not pass verification.
func packageReason(result ComponentResult) string {
	if result.HasVerifiedPackage {
		return ReasonVerified
	}
	return result.Reason
}

// frameworkReason names why the framework compatibility check passed or failed.
func frameworkReason(result ComponentResult) string {
	if len(result.Incompatible) == 0 {
		return ReasonCompatible
	}
	return ReasonIncompatibleFramework
}

// frameworkMessageInStatus renders the framework check result.
func frameworkMessageInStatus(result ComponentResult) string {
	if len(result.Incompatible) == 0 {
		return "目标框架版本在当前内核支持的版本范围内"
	}
	return result.Message
}

// dependencyReason names why the dependency check did not pass.
func dependencyReason(result ComponentResult) string {
	if result.HasMetDependencies {
		return ReasonMet
	}
	return ReasonDependencyMissing
}

// dependencyMessage lists the unmet edges, or states that every edge is met.
func dependencyMessage(result ComponentResult) string {
	if result.HasMetDependencies {
		return "声明的依赖均已满足"
	}
	if len(result.Missing) > 0 {
		return "依赖未满足：" + strings.Join(result.Missing, "; ")
	}
	return result.Message
}

// contributionReason names why contributions are not all active.
func contributionReason(result ComponentResult) string {
	switch result.Phase {
	case PhaseDisabled:
		return ReasonDisabled
	}
	if contributionsLoaded(result) {
		return ReasonLoaded
	}
	if result.HasMetDependencies {
		return ReasonContributionFailed
	}
	return ReasonDependencyMissing
}

// contributionMessage explains the contribution condition.
func contributionMessage(result ComponentResult) string {
	if result.Phase == PhaseDisabled {
		return "组件已停用，声明的贡献已撤除"
	}
	switch {
	case contributionsLoaded(result):
		return "声明的贡献已全部装载"
	case !result.HasMetDependencies:
		return "依赖缺失时不激活任何贡献"
	default:
		return problemMessage(result.Problems)
	}
}
