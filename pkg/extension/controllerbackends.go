package extension

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/controllerbackend"
	"github.com/tsic404/kosd/pkg/markers"
)

// ControllerBackendOptions configure the resident producer of controller
// backends: where the installation keeps its objects, which install instance
// approves the backends, and where the installed packages are read from
// (ADR-051).
type ControllerBackendOptions struct {
	// Namespace is the KOS namespace the installation owns.
	Namespace string
	// Install names the install instance the backends belong to. Empty selects
	// Namespace, which is the identity the install command writes into its
	// approval.
	Install string
	// Applications are the application namespaces the installation approved;
	// namespaced grants are written in them too (KOSD-C-107).
	Applications []string
	// Approvals are the installation's independent controller approvals. They
	// are the only source of the shared class delete exception; a declaration
	// request without a matching approval grants nothing (ADR-059).
	Approvals []ControllerApproval
	// Artifacts resolves a component's package reference to its bytes.
	Artifacts ArtifactSource
	// Now overrides the clock that stamps each reconciled registration entry;
	// nil uses time.Now.
	Now func() time.Time
}

// ControllerApproval is one installation approval of a controller backend. It
// binds the verified package digest and controller identity the installation
// approved, plus the namespaced shared classes and namespaces where the
// ADR-059 single-object delete exception applies. A changed package digest
// therefore revokes the old approval (KOSD-C-107, KOSD-C-108).
type ControllerApproval struct {
	// Digest is the verified package digest in its sha256:<hex> wire form.
	Digest string
	// Controller is the declared controller ID.
	Controller string
	// SharedClassDelete lists the approved class grants.
	SharedClassDelete []SharedClassDeleteApproval
}

// SharedClassDeleteApproval is one approved namespaced shared class and the
// namespaces its single-object delete applies to.
type SharedClassDeleteApproval struct {
	Group      string
	Resource   string
	Namespaces []string
}

// controllerBackendStep is one round's backend work: the documents it writes,
// the objects they cover, the accounts the round runs, and the accounts an
// unreadable declaration keeps in place.
type controllerBackendStep struct {
	documents []controllerbackend.Document
	spec      controllerbackend.Spec
	desired   map[objectKey]bool
	accounts  map[string]bool
	known     map[string]bool
	held      map[string]bool
}

// objectKey identifies one object the round writes or revokes.
type objectKey struct {
	resource  string
	namespace string
	name      string
}

// ReconcileControllerBackends produces the controller backends the installed
// components declare and revokes the ones their declarations no longer name
// (ADR-051, KOSD-C-106, KOSD-C-111). It runs on the installation identity, so
// the same round that renders a backend also withdraws it; the control plane
// never writes either (KOSD-C-115).
//
// The registration documents are updated with exactly the backends of this
// round, each carrying the instant this round reconciled it. A backend that
// stopped is no longer registered. The round returns an error when any object
// could not be written, which keeps a partially applied round from being
// reported as success; the next tick retries.
func ReconcileControllerBackends(ctx context.Context, client dynamic.Interface, options ControllerBackendOptions) error {
	if client == nil {
		return nil
	}
	if options.Namespace == "" {
		return errors.New("controller backends need the installation namespace")
	}
	if options.Artifacts == nil {
		// Without the package source the round cannot tell a withdrawn
		// declaration from an unreadable one, so it must not revoke anything
		// (KOSD-C-102).
		return nil
	}
	install := options.Install
	if install == "" {
		install = options.Namespace
	}
	step, err := controllerBackendStepFor(ctx, client, options, install)
	if err != nil {
		return err
	}
	for _, document := range step.documents {
		if registrationDocument(document) {
			continue
		}
		if err := applyControllerBackendDocument(ctx, client, document); err != nil {
			return err
		}
	}
	if len(step.spec.Backends) > 0 {
		// The permission check has to see the grants this round wrote, so it
		// runs after them and before the registration entry claims a backend
		// is runnable (KOSD-C-107, KOSD-C-110). A refused or failed check
		// records the backend unverified instead of aborting the round.
		granted := append([]string{options.Namespace}, options.Applications...)
		for index := range step.spec.Backends {
			verified, unverifiable, problem := controllerPermissionsVerified(ctx, client, step.spec.Backends[index], granted)
			step.spec.Backends[index].PermissionsVerified = verified
			step.spec.Backends[index].PermissionsUnverifiable = unverifiable
			if problem != "" {
				step.spec.Backends[index].PermissionsProblem = problem
			}
		}
		rendered, err := controllerbackend.Documents(step.spec)
		if err != nil {
			return fmt.Errorf("render controller registrations: %w", err)
		}
		step.documents = rendered
	}
	for _, document := range step.documents {
		if !registrationDocument(document) {
			continue
		}
		if err := applyControllerBackendDocument(ctx, client, document); err != nil {
			return err
		}
	}
	return revokeControllerBackendObjects(ctx, client, options, install, step)
}

// controllerReadVerbs are the verbs the read grants carry; the permission check
// asks for exactly those.
var controllerReadVerbs = []string{"get", "list", "watch"}

// registrationDocument reports whether one rendered document is a registration
// document, which a round writes only after the permission check.
func registrationDocument(document controllerbackend.Document) bool {
	if document.GVR.Resource != "configmaps" {
		return false
	}
	name := document.Object.GetName()
	return name == controllerbackend.ControllerRuntimeConfigMap || name == controllerbackend.CredentialBindingConfigMap
}

// controllerPermissionsVerified asks the API server whether the backend
// account's effective permissions cover the declared writes and effective read
// grants in every approved namespace (KOSD-C-107, KOSD-C-108). Observed
// classes trigger rounds but grant no permissions, so they are not asked
// (KOSD-C-078, KOSD-C-118). It reports a confirmation, an unverifiable answer,
// and the declaration or approval problem that keeps the backend unready. A
// backend that declares no class is not verified: there is nothing the
// installation could have confirmed.
func controllerPermissionsVerified(ctx context.Context, client dynamic.Interface, backend controllerbackend.Backend, namespaces []string) (bool, bool, string) {
	if len(backend.Manages) == 0 && len(backend.Observes) == 0 && len(backend.Reads) == 0 {
		return false, false, ""
	}
	if backend.PermissionsProblem != "" {
		return false, false, backend.PermissionsProblem
	}
	for _, class := range backend.Manages {
		if class.Exclusive {
			for _, verb := range []string{"create", "update", "patch"} {
				if ok, unverifiable, problem := verifyPermission(ctx, client, backend, class, "", verb, classNamespaces(class, namespaces)); !ok {
					return false, unverifiable, problem
				}
			}
		}
		if class.Status {
			for _, verb := range []string{"update", "patch"} {
				if ok, unverifiable, problem := verifyPermission(ctx, client, backend, class, "status", verb, classNamespaces(class, namespaces)); !ok {
					return false, unverifiable, problem
				}
			}
		}
		if class.Namespaced && len(class.DeleteNamespaces) > 0 {
			for _, namespace := range class.DeleteNamespaces {
				if ok, unverifiable, problem := verifyPermission(ctx, client, backend, class, "", "delete", []string{namespace}); !ok {
					return false, unverifiable, problem
				}
			}
		}
	}
	type readCheck struct {
		class      controllerbackend.Class
		namespaces []string
	}
	checks := make([]readCheck, 0, len(backend.Reads))
	seenReads := map[string]bool{}
	for _, class := range backend.Reads {
		key := class.Group + "/" + class.Resource + "/" + fmt.Sprint(class.Namespaced)
		if seenReads[key] {
			continue
		}
		seenReads[key] = true
		checks = append(checks, readCheck{class: class, namespaces: readClassNamespaces(class, namespaces)})
	}
	for _, check := range checks {
		for _, verb := range controllerReadVerbs {
			if ok, unverifiable, problem := verifyPermission(ctx, client, backend, check.class, "", verb, check.namespaces); !ok {
				return false, unverifiable, problem
			}
		}
	}
	return true, false, ""
}

// readClassNamespaces lists the namespaces a read grant covers: a class the
// declaration narrowed keeps only its effective approved namespaces, while the
// pre-1.3 unrestricted form covers every approved namespace (KOSD-C-118).
func readClassNamespaces(class controllerbackend.Class, namespaces []string) []string {
	if !class.Namespaced {
		return []string{""}
	}
	if len(class.ReadNamespaces) > 0 {
		return class.ReadNamespaces
	}
	return namespaces
}

// classNamespaces lists the namespaces a class's grant covers: every approved
// namespace for a namespaced class, and the empty namespace the ClusterRole
// grant lives in for a cluster-scoped one.
func classNamespaces(class controllerbackend.Class, namespaces []string) []string {
	if !class.Namespaced {
		return []string{""}
	}
	return namespaces
}

// verifyPermission asks one resource, subresource, verb and namespace question
// for every namespace the class grant covers. A missing grant is a confirmed
// denial; an API server that cannot answer keeps the evidence missing rather
// than reporting a denial (KOSD-C-110, KOSD-C-116).
func verifyPermission(ctx context.Context, client dynamic.Interface, backend controllerbackend.Backend, class controllerbackend.Class, subresource, verb string, namespaces []string) (bool, bool, string) {
	if len(namespaces) == 0 {
		return false, false, fmt.Sprintf("缺少 %s/%s 的授权：没有获准的命名空间", class.Group, class.Resource)
	}
	for _, namespace := range namespaces {
		allowed, answered := permissionIn(ctx, client, backend, class, subresource, verb, namespace)
		if !answered {
			return false, true, ""
		}
		if !allowed {
			scope := "集群作用域"
			if namespace != "" {
				scope = "命名空间 " + namespace
			}
			return false, false, fmt.Sprintf("缺少 %s/%s%s 的 %s 授权（%s）", class.Group, class.Resource,
				subresourceSuffix(subresource), verb, scope)
		}
	}
	return true, false, ""
}

// subresourceSuffix renders a subresource for a diagnostic.
func subresourceSuffix(subresource string) string {
	if subresource == "" {
		return ""
	}
	return "/" + subresource
}

// permissionIn asks one SubjectAccessReview question. answered is false when
// the API server could not return a decision; such a question is not an
// allowance (KOSD-C-107). An evaluation error without an allow or deny
// decision leaves the answer missing, while a decision stands even when the
// evaluation reported an error (KOSD-C-110, KOSD-C-116).
func permissionIn(ctx context.Context, client dynamic.Interface, backend controllerbackend.Backend, class controllerbackend.Class, subresource, verb, namespace string) (bool, bool) {
	attributes := map[string]any{
		"group": class.Group, "resource": class.Resource, "verb": verb,
	}
	if subresource != "" {
		attributes["subresource"] = subresource
	}
	if namespace != "" {
		attributes["namespace"] = namespace
	}
	review := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "authorization.k8s.io/v1",
		"kind":       "SubjectAccessReview",
		"spec": map[string]any{
			"user":               "system:serviceaccount:" + backend.Namespace + ":" + backend.ServiceAccount,
			"resourceAttributes": attributes,
		},
	}}
	created, err := client.Resource(schema.GroupVersionResource{
		Group: "authorization.k8s.io", Version: "v1", Resource: "subjectaccessreviews",
	}).Create(ctx, review, metav1.CreateOptions{FieldManager: InstallerServiceAccount})
	if err != nil {
		return false, false
	}
	status, found, err := unstructured.NestedMap(created.Object, "status")
	if err != nil || !found {
		return false, false
	}
	allowed, hasAllowed := status["allowed"].(bool)
	if !hasAllowed {
		return false, false
	}
	if allowed {
		return true, true
	}
	if denied, _ := status["denied"].(bool); denied {
		return false, true
	}
	if evaluationError, _ := status["evaluationError"].(string); evaluationError != "" {
		return false, false
	}
	return false, true
}

// controllerBackendStepFor reads the installed declarations and turns them into
// the documents of this round. A component whose package cannot be verified,
// or whose controller declares no digest-pinned runtime, contributes nothing:
// the round neither writes a backend for it nor claims one is running
// (KOSD-C-102, KOSD-C-106).
func controllerBackendStepFor(ctx context.Context, client dynamic.Interface, options ControllerBackendOptions, install string) (controllerBackendStep, error) {
	step := controllerBackendStep{desired: map[objectKey]bool{}, accounts: map[string]bool{}, known: map[string]bool{}, held: map[string]bool{}}
	backends, err := declaredControllerBackends(ctx, client, options.Artifacts, options.Namespace, install, step.held, options.Approvals, options.Applications)
	if err != nil {
		return step, err
	}
	spec := controllerbackend.Spec{
		Namespace:    options.Namespace,
		Install:      install,
		Applications: options.Applications,
		Backends:     backends,
		ObservedAt:   controllerBackendClock(options)(),
	}
	// The entry material is reused when the installation already holds it, so
	// a round without backends does not rotate the control plane's identity.
	spec.ServingCertificate = storedCertificate(ctx, client, options.Namespace, controllerbackend.CredentialServerSecret)
	spec.KernelCertificate = storedCertificate(ctx, client, options.Namespace, controllerbackend.KernelClientSecret)
	spec.CertificateAuthority = storedCertificateAuthority(ctx, client, options.Namespace)
	for index := range spec.Backends {
		step.accounts[spec.Backends[index].ServiceAccount] = true
		// A running backend keeps presenting the identity its Secret carries;
		// minting a new one every round would rewrite the certificate, the
		// binding fingerprint and every workload's mounted material.
		spec.Backends[index].ClientCertificate = storedCertificate(ctx, client, options.Namespace, spec.Backends[index].ServiceAccount+"-client")
	}
	existingRegistrations, existingBindings, err := storedBackendEntries(ctx, client, options.Namespace)
	if err != nil {
		return step, err
	}
	for _, entry := range existingBindings {
		if entry.ServiceAccount == "" || (entry.Install != "" && entry.Install != install) {
			continue
		}
		step.known[entry.ServiceAccount] = true
	}
	// The installation's permission check is what makes a backend ready
	// (KOSD-C-107, KOSD-C-110). A resident round has no new evidence to
	// recompute it, so it carries the stored result and leaves a newly
	// approved backend unverified instead of assuming it.
	verified := make(map[string]bool, len(existingRegistrations))
	for _, entry := range existingRegistrations {
		if entry.Install != "" && entry.Install != install {
			continue
		}
		verified[entry.Identifier+"\x00"+entry.Controller] = entry.PermissionsVerified
	}
	for index := range spec.Backends {
		spec.Backends[index].PermissionsVerified = verified[spec.Backends[index].Identifier+"\x00"+spec.Backends[index].Controller]
	}
	spec.RetainedRegistrations, spec.RetainedBindings = retainedBackendEntries(existingRegistrations, existingBindings, install, step.held)
	documents, err := controllerbackend.Documents(spec)
	if err != nil {
		return step, fmt.Errorf("render controller backends: %w", err)
	}
	// The registration is rendered again after the permission check; adopting
	// the material this render minted keeps that second render byte-identical
	// apart from permissionsVerified, instead of rotating a new backend's
	// certificate behind the workload that already mounted the first one.
	if err := adoptIssuedCertificates(&spec, documents); err != nil {
		return step, err
	}
	step.spec = spec
	step.documents = documents
	for _, document := range documents {
		step.desired[documentKey(document)] = true
	}
	return step, nil
}

// adoptIssuedCertificates records the identity material one render produced, so
// a later render of the same round reuses it.
func adoptIssuedCertificates(spec *controllerbackend.Spec, documents []controllerbackend.Document) error {
	for index := range spec.Backends {
		issued, err := renderedCertificate(documents, spec.Backends[index].ServiceAccount+"-client")
		if err != nil {
			return err
		}
		spec.Backends[index].ClientCertificate = issued
	}
	serving, err := renderedCertificate(documents, controllerbackend.CredentialServerSecret)
	if err != nil {
		return err
	}
	spec.ServingCertificate = serving
	kernel, err := renderedCertificate(documents, controllerbackend.KernelClientSecret)
	if err != nil {
		return err
	}
	spec.KernelCertificate = kernel
	authority, err := renderedCertificateWith(documents, controllerbackend.CredentialClientCASecret,
		controllerbackend.CredentialClientCAKey, controllerbackend.CredentialClientCAKeyKey)
	if err != nil {
		return err
	}
	spec.CertificateAuthority = authority
	return nil
}

// renderedCertificate reads the tls material one rendered Secret carries.
func renderedCertificate(documents []controllerbackend.Document, name string) (*controllerbackend.Certificate, error) {
	return renderedCertificateWith(documents, name, controllerbackend.CredentialClientCertKey, controllerbackend.CredentialClientKeyKey)
}

// renderedCertificateWith reads one rendered Secret under its own key names.
func renderedCertificateWith(documents []controllerbackend.Document, name, certKey, keyKey string) (*controllerbackend.Certificate, error) {
	for _, document := range documents {
		if document.GVR.Resource != "secrets" || document.Object.GetName() != name {
			continue
		}
		data, _, err := unstructured.NestedStringMap(document.Object.Object, "data")
		if err != nil {
			return nil, fmt.Errorf("read rendered secret %s: %w", name, err)
		}
		certPEM, err := base64.StdEncoding.DecodeString(data[certKey])
		if err != nil {
			return nil, fmt.Errorf("decode rendered secret %s: %w", name, err)
		}
		keyPEM, err := base64.StdEncoding.DecodeString(data[keyKey])
		if err != nil {
			return nil, fmt.Errorf("decode rendered secret %s: %w", name, err)
		}
		issued, err := controllerbackend.CertificateFromPEM(certPEM, keyPEM)
		if err != nil {
			return nil, fmt.Errorf("read rendered secret %s: %w", name, err)
		}
		return &issued, nil
	}
	return nil, fmt.Errorf("the render carries no secret %s", name)
}

// storedCertificateAuthority reads the authority that signs backend client
// certificates. A missing or unreadable Secret yields nil, which mints one.
func storedCertificateAuthority(ctx context.Context, client dynamic.Interface, namespace string) *controllerbackend.Certificate {
	object, err := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "secrets"}).
		Namespace(namespace).Get(ctx, controllerbackend.CredentialClientCASecret, metav1.GetOptions{})
	if err != nil {
		return nil
	}
	certPEM, err := secretData(object, controllerbackend.CredentialClientCAKey)
	if err != nil {
		return nil
	}
	keyPEM, err := secretData(object, controllerbackend.CredentialClientCAKeyKey)
	if err != nil {
		return nil
	}
	certificate, err := controllerbackend.CertificateFromPEM(certPEM, keyPEM)
	if err != nil {
		return nil
	}
	return &certificate
}

// controllerBackendClock resolves the round's clock.
func controllerBackendClock(options ControllerBackendOptions) func() time.Time {
	if options.Now != nil {
		return options.Now
	}
	return time.Now
}

// storedBackendEntries reads the registration and binding entries the
// installation already wrote. Both documents are pre-created and only ever
// updated, so a missing document is an installation that has not written them
// yet (KOSD-C-116).
func storedBackendEntries(ctx context.Context, client dynamic.Interface, namespace string) ([]controllerbackend.RetainedRegistration, []controllerbackend.RetainedBinding, error) {
	configMaps := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace(namespace)
	registrations, err := storedRegistrations(ctx, configMaps)
	if err != nil {
		return nil, nil, err
	}
	bindings, err := storedBindings(ctx, configMaps)
	if err != nil {
		return nil, nil, err
	}
	return registrations, bindings, nil
}

// retainedBackendEntries keeps the stored entries of backends an unreadable
// declaration holds in place. An unreadable package is not a withdrawal, so
// those entries stay exactly as they were, including their own last
// observation (KOSD-C-102, KOSD-C-116).
func retainedBackendEntries(registrations []controllerbackend.RetainedRegistration, bindings []controllerbackend.RetainedBinding, install string, held map[string]bool) ([]controllerbackend.RetainedRegistration, []controllerbackend.RetainedBinding) {
	if len(held) == 0 {
		return nil, nil
	}
	var retainedRegistrations []controllerbackend.RetainedRegistration
	for _, entry := range registrations {
		if entry.Install != "" && entry.Install != install {
			continue
		}
		if held[entry.Component+"-controller"] {
			retainedRegistrations = append(retainedRegistrations, entry)
		}
	}
	var retainedBindings []controllerbackend.RetainedBinding
	for _, entry := range bindings {
		if entry.Install != "" && entry.Install != install {
			continue
		}
		if held[entry.ServiceAccount] {
			retainedBindings = append(retainedBindings, entry)
		}
	}
	return retainedRegistrations, retainedBindings
}

// storedRegistrations decodes the run-registration entries the installation
// already wrote.
func storedRegistrations(ctx context.Context, configMaps dynamic.ResourceInterface) ([]controllerbackend.RetainedRegistration, error) {
	stored, err := configMaps.Get(ctx, controllerbackend.ControllerRuntimeConfigMap, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the controller registration: %w", err)
	}
	encoded, _, err := unstructured.NestedString(stored.Object, "data", controllerbackend.ControllerRuntimeConfigKey)
	if err != nil || encoded == "" {
		return nil, err
	}
	var entries []controllerbackend.RetainedRegistration
	if err := json.Unmarshal([]byte(encoded), &entries); err != nil {
		return nil, fmt.Errorf("decode the controller registration: %w", err)
	}
	return entries, nil
}

// storedBindings decodes the credential-binding entries the installation
// already wrote.
func storedBindings(ctx context.Context, configMaps dynamic.ResourceInterface) ([]controllerbackend.RetainedBinding, error) {
	stored, err := configMaps.Get(ctx, controllerbackend.CredentialBindingConfigMap, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the credential bindings: %w", err)
	}
	encoded, _, err := unstructured.NestedString(stored.Object, "data", controllerbackend.CredentialBindingConfigKey)
	if err != nil || encoded == "" {
		return nil, err
	}
	var entries []controllerbackend.RetainedBinding
	if err := json.Unmarshal([]byte(encoded), &entries); err != nil {
		return nil, fmt.Errorf("decode the credential bindings: %w", err)
	}
	return entries, nil
}

// declaredControllerBackends lists the installed components and turns the
// controller declarations of their digest-verified packages into backends
// (ADR-049, KOSD-C-106). It mirrors the install command's selection: only a
// digest-pinned runtime image starts a backend, and a class the declaration
// does not serve is refused rather than guessed. The accounts of components
// whose package cannot be verified are reported as held, so the revocation
// step leaves them alone (KOSD-C-102).
func declaredControllerBackends(ctx context.Context, client dynamic.Interface, artifacts ArtifactSource, namespace, install string, held map[string]bool, approvals []ControllerApproval, applications []string) ([]controllerbackend.Backend, error) {
	plural, known := api.ResourceName("SystemComponent")
	if !known {
		return nil, fmt.Errorf("no resource name for SystemComponent")
	}
	list, err := client.Resource(schema.GroupVersionResource{
		Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: plural,
	}).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list system components: %w", err)
	}
	installationNamespaces := append([]string{namespace}, applications...)
	var backends []controllerbackend.Backend
	for index := range list.Items {
		object := &list.Items[index]
		attribution, err := markers.AttributionOf(object.GetLabels())
		if err != nil || attribution != markers.AttributionManaged {
			continue
		}
		// A component whose contributions are withdrawn runs no backend; the
		// revocation step removes what it had (KOSD-C-111).
		phase, _, err := unstructured.NestedString(object.Object, "status", "phase")
		if err != nil || !phaseContributing(phase) || object.GetDeletionTimestamp() != nil {
			continue
		}
		declaration, digest, readable := verifiedDeclaration(ctx, object, artifacts)
		if !readable {
			// An unreadable declaration is not a withdrawal: its backends stay
			// exactly as they are until the package verifies again
			// (KOSD-C-102).
			held[object.GetName()+"-controller"] = true
			continue
		}
		backends = append(backends, controllerBackendsOf(object.GetName(), declaration, digest, namespace, install, approvals, installationNamespaces)...)
	}
	sort.Slice(backends, func(left, right int) bool {
		if backends[left].ServiceAccount != backends[right].ServiceAccount {
			return backends[left].ServiceAccount < backends[right].ServiceAccount
		}
		return backends[left].Controller < backends[right].Controller
	})
	return backends, nil
}

// controllerBackendsOf maps one component's controllers to backends. A
// controller without a digest-pinned runtime image, or one naming a class the
// declaration does not serve, is skipped: reporting a backend ready that
// nothing stands behind would be a claim, not an observation (KOSD-C-106,
// KOSD-C-110). Each managed class is classified as exclusive or shared, and
// the ADR-059 delete exception is granted only where the declaration requests
// it and the independent installation approval matches (KOSD-C-107).
func controllerBackendsOf(component string, declaration Loaded, digest, namespace, install string, approvals []ControllerApproval, installationNamespaces []string) []controllerbackend.Backend {
	serviceAccount := component + "-controller"
	served := make(map[schema.GroupKind]controllerbackend.Class, len(declaration.Contributions.ObjectClasses))
	classes := make(map[schema.GroupKind]ObjectClass, len(declaration.Contributions.ObjectClasses))
	for _, class := range declaration.Contributions.ObjectClasses {
		served[class.GroupKind().Schema()] = controllerbackend.Class{
			Group: class.Group, Kind: class.Kind, Resource: class.Resource, Namespaced: class.Namespaced,
		}
		classes[class.GroupKind().Schema()] = class
	}
	var backends []controllerbackend.Backend
	for _, controller := range declaration.Contributions.Controllers {
		if controller.Runtime == nil || !controllerbackend.DigestPinned(controller.Runtime.Image) {
			continue
		}
		manages, managed := resolvedClasses(controller.Manages, served)
		observes, observed := resolvedClasses(controller.Observes, served)
		if !managed || !observed {
			continue
		}
		deleteGrants, problems := sharedClassDeleteGrants(controller, declaration, digest, approvals, installationNamespaces)
		for index := range manages {
			resolved := manages[index]
			class, ok := classes[schema.GroupKind{Group: resolved.Group, Kind: resolved.Kind}]
			if !ok {
				continue
			}
			resolved.Status = true
			resolved.Exclusive = classIsExclusive(declaration, class)
			resolved.DeleteNamespaces = deleteGrants[resolved.Group+"/"+resolved.Resource]
			manages[index] = resolved
		}
		backends = append(backends, controllerbackend.Backend{
			Component:          component,
			Identifier:         declaration.Identifier,
			Controller:         controller.ID,
			Group:              declaration.APIGroup,
			Manages:            manages,
			Observes:           observes,
			Reads:              readClasses(declaration, served, installationNamespaces),
			Image:              controller.Runtime.Image,
			Endpoint:           "https://" + serviceAccount + "." + namespace + ".svc:8443",
			ServiceAccount:     serviceAccount,
			Namespace:          namespace,
			PermissionsProblem: strings.Join(problems, "; "),
		})
	}
	return backends
}

// classIsExclusive reports whether a class's main resource is written only by
// one controller and its user writer set is explicitly empty (KOSD-C-107). A
// non-empty role set, an omitted set, null and an invalid value are all shared.
func classIsExclusive(declaration Loaded, class ObjectClass) bool {
	managers := 0
	for _, controller := range declaration.Contributions.Controllers {
		for _, managed := range controller.Manages {
			if managed.Schema() == class.GroupKind().Schema() {
				managers++
			}
		}
	}
	if managers != 1 {
		return false
	}
	for _, permission := range declaration.Permissions {
		if permission.ObjectWriters == nil {
			continue
		}
		if permission.Contribution != class.Kind && permission.Contribution != class.Group+"/"+class.Kind {
			continue
		}
		return len(permission.ObjectWriters) == 0
	}
	return false
}

// sharedClassDeleteGrants matches the controller's runtime.sharedClassDelete
// requests with the installation approvals and the installation namespaces
// (KOSD-C-107). Every invalid or unapproved request becomes one diagnostic and
// grants nothing; the backend stays unready.
func sharedClassDeleteGrants(controller Controller, declaration Loaded, digest string, approvals []ControllerApproval, installationNamespaces []string) (map[string][]string, []string) {
	grants := map[string][]string{}
	var problems []string
	runtime := controller.Runtime
	if runtime == nil {
		return grants, problems
	}
	if runtime.SharedClassDeleteInvalid {
		problems = append(problems, "runtime.sharedClassDelete 必须是 {group, resource} 对象的数组")
	}
	if len(runtime.SharedClassDelete) == 0 {
		return grants, problems
	}
	installation := map[string]bool{}
	for _, namespace := range installationNamespaces {
		if namespace != "" {
			installation[namespace] = true
		}
	}
	seen := map[string]bool{}
	for _, request := range runtime.SharedClassDelete {
		label := request.Group + "/" + request.Resource
		if strings.TrimSpace(request.Group) == "" || strings.TrimSpace(request.Resource) == "" ||
			strings.TrimSpace(request.Group) != request.Group || strings.TrimSpace(request.Resource) != request.Resource {
			problems = append(problems, "runtime.sharedClassDelete 条目 "+label+" 需要非空的 group 与 resource")
			continue
		}
		if strings.ContainsAny(request.Group, "*/") || strings.ContainsAny(request.Resource, "*/") {
			problems = append(problems, "runtime.sharedClassDelete 条目 "+label+" 不能是通配或子资源")
			continue
		}
		var class *ObjectClass
		for index := range declaration.Contributions.ObjectClasses {
			candidate := &declaration.Contributions.ObjectClasses[index]
			if candidate.Group == request.Group && candidate.Resource == request.Resource {
				class = candidate
				break
			}
		}
		if class == nil {
			problems = append(problems, "runtime.sharedClassDelete 条目 "+label+" 不是本扩展声明的已服务类")
			continue
		}
		if !class.Namespaced {
			problems = append(problems, "runtime.sharedClassDelete 条目 "+label+" 不能申请集群级共享类删除")
			continue
		}
		managed := false
		for _, candidate := range controller.Manages {
			if candidate.Schema() == class.GroupKind().Schema() {
				managed = true
				break
			}
		}
		if !managed {
			problems = append(problems, "runtime.sharedClassDelete 条目 "+label+" 不是本控制器管理的类")
			continue
		}
		if classIsExclusive(declaration, *class) {
			problems = append(problems, "runtime.sharedClassDelete 条目 "+label+" 不能申请独占类，只接受命名空间共享类")
			continue
		}
		if seen[label] {
			problems = append(problems, "runtime.sharedClassDelete 条目 "+label+" 重复声明")
			delete(grants, label)
			continue
		}
		seen[label] = true
		namespaces := approvedDeleteNamespaces(approvals, digest, controller.ID, request.Group, request.Resource, installation)
		if len(namespaces) == 0 {
			problems = append(problems, "runtime.sharedClassDelete 条目 "+label+" 没有与包摘要和控制器匹配的安装批准及获准命名空间")
			continue
		}
		grants[label] = namespaces
	}
	return grants, problems
}

// approvedDeleteNamespaces intersects the matching installation approval's
// namespaces with the namespaces the installation approved (KOSD-C-107).
func approvedDeleteNamespaces(approvals []ControllerApproval, digest, controller, group, resource string, installation map[string]bool) []string {
	seen := map[string]bool{}
	var namespaces []string
	for _, approval := range approvals {
		if approval.Digest != digest || approval.Controller != controller {
			continue
		}
		for _, grant := range approval.SharedClassDelete {
			if grant.Group != group || grant.Resource != resource {
				continue
			}
			for _, namespace := range grant.Namespaces {
				if !installation[namespace] || seen[namespace] {
					continue
				}
				seen[namespace] = true
				namespaces = append(namespaces, namespace)
			}
		}
	}
	sort.Strings(namespaces)
	return namespaces
}

// coreReadClasses is the explicit core-group table a declared read scope
// resolves through. A core resource name cannot be derived from its kind, and
// a guessed plural grants a resource that does not exist, so only entries named
// here are granted; an empty group in a read scope means this table and
// nothing else (KOSD-C-118).
var coreReadClasses = map[string]controllerbackend.Class{
	"Event": {Kind: "Event", Resource: "events", Namespaced: true},
}

// readClasses resolves a declaration's declared read scope into the exact
// resources and effective namespaces the backend identity may read
// (KOSD-C-118). Every declared class must resolve to a resource and a scope: an
// extension class the declaration serves, a kernel class the kernel model
// names, or a core class in the explicit table. A class that resolves to none
// is dropped instead of guessed, and a bare group entry grants nothing -- only
// classes name resources, so an empty group never widens into the whole core
// group or into another group. Multiple read scopes naming the same class merge
// their namespaces, an unrestricted scope covers every approved namespace, and
// a scope whose namespaces are all outside the installation approves nothing.
func readClasses(declaration Loaded, served map[schema.GroupKind]controllerbackend.Class, approved []string) []controllerbackend.Class {
	approvedSet := make(map[string]bool, len(approved))
	for _, namespace := range approved {
		if namespace != "" {
			approvedSet[namespace] = true
		}
	}
	type readScope struct {
		class        controllerbackend.Class
		namespaces   map[string]bool
		unrestricted bool
	}
	scopes := make(map[schema.GroupKind]*readScope)
	order := make([]schema.GroupKind, 0)
	for _, permission := range declaration.Permissions {
		for _, class := range permission.ReadScope.Kinds {
			key := class.Schema()
			scope, seen := scopes[key]
			if !seen {
				resolved, ok := served[key]
				if !ok {
					resolved, ok = knownReadClass(class)
				}
				if !ok || resolved.Resource == "" {
					continue
				}
				scope = &readScope{class: resolved, namespaces: map[string]bool{}}
				scopes[key] = scope
				order = append(order, key)
			}
			if !scope.class.Namespaced {
				continue
			}
			if len(permission.ReadScope.Namespaces) == 0 {
				scope.unrestricted = true
				continue
			}
			for _, namespace := range permission.ReadScope.Namespaces {
				if approvedSet[namespace] {
					scope.namespaces[namespace] = true
				}
			}
		}
	}
	reads := make([]controllerbackend.Class, 0, len(order))
	for _, key := range order {
		scope := scopes[key]
		resolved := scope.class
		if resolved.Namespaced {
			namespaces := make([]string, 0, len(scope.namespaces))
			if scope.unrestricted {
				for namespace := range approvedSet {
					namespaces = append(namespaces, namespace)
				}
			} else {
				for namespace := range scope.namespaces {
					namespaces = append(namespaces, namespace)
				}
			}
			if len(namespaces) == 0 {
				continue
			}
			sort.Strings(namespaces)
			resolved.ReadNamespaces = namespaces
		}
		reads = append(reads, resolved)
	}
	return reads
}

// knownReadClass resolves a declared class the extension does not serve: a
// kernel class through the kernel model, a core class through the explicit
// table. Anything else is unknown and grants nothing (KOSD-C-118).
func knownReadClass(class GroupKind) (controllerbackend.Class, bool) {
	if class.Group == "" {
		resolved, ok := coreReadClasses[class.Kind]
		if !ok {
			return controllerbackend.Class{}, false
		}
		return resolved, true
	}
	if class.Group != api.Group {
		return controllerbackend.Class{}, false
	}
	resource, named := api.ResourceName(class.Kind)
	scope, scoped := api.ScopeOf(class.Kind)
	if !named || !scoped {
		return controllerbackend.Class{}, false
	}
	return controllerbackend.Class{
		Group: class.Group, Kind: class.Kind, Resource: resource,
		Namespaced: scope == api.ScopeNamespaced,
	}, true
}

// resolvedClasses resolves the declared classes into the resources and scopes
// the RBAC names. A kernel class is served under its kernel resource and
// kernel scope; an extension class under what its own declaration names. A
// class that resolves to neither fails the controller instead of being
// guessed: a made-up plural grants a resource that does not exist
// (KOSD-C-106, KOSD-C-107).
func resolvedClasses(classes []GroupKind, served map[schema.GroupKind]controllerbackend.Class) ([]controllerbackend.Class, bool) {
	resolved := make([]controllerbackend.Class, 0, len(classes))
	for _, class := range classes {
		known, ok := served[class.Schema()]
		if !ok && class.Group == api.Group {
			if resource, named := api.ResourceName(class.Kind); named {
				if scope, scoped := api.ScopeOf(class.Kind); scoped {
					known, ok = controllerbackend.Class{
						Group: class.Group, Kind: class.Kind, Resource: resource,
						Namespaced: scope == api.ScopeNamespaced,
					}, true
				}
			}
		}
		if !ok || known.Resource == "" {
			return nil, false
		}
		resolved = append(resolved, known)
	}
	return resolved, true
}

// storedCertificate reads an identity the installation already wrote. A
// missing or unreadable Secret yields nil, which mints a new identity instead
// of leaving the backend without one.
func storedCertificate(ctx context.Context, client dynamic.Interface, namespace, name string) *controllerbackend.Certificate {
	object, err := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "secrets"}).
		Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil
	}
	certPEM, err := secretData(object, controllerbackend.CredentialClientCertKey)
	if err != nil {
		return nil
	}
	keyPEM, err := secretData(object, controllerbackend.CredentialClientKeyKey)
	if err != nil {
		return nil
	}
	certificate, err := controllerbackend.CertificateFromPEM(certPEM, keyPEM)
	if err != nil {
		return nil
	}
	return &certificate
}

// secretData decodes one stored Secret value.
func secretData(object *unstructured.Unstructured, key string) ([]byte, error) {
	encoded, found, err := unstructured.NestedString(object.Object, "data", key)
	if err != nil || !found {
		return nil, fmt.Errorf("secret %s carries no %s", object.GetName(), key)
	}
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("secret %s key %s: %w", object.GetName(), key, err)
	}
	return decoded, nil
}

// documentKey names one rendered object.
func documentKey(document controllerbackend.Document) objectKey {
	return objectKey{
		resource:  document.GVR.Resource,
		namespace: document.Object.GetNamespace(),
		name:      document.Object.GetName(),
	}
}

// applyControllerBackendDocument writes one rendered object. An object that
// already exists with this round's shape is left alone, so a resident round
// does not rewrite certificates or workloads every tick; a changed shape is
// replaced, so a narrowed declaration takes effect instead of drifting
// (KOSD-C-108).
func applyControllerBackendDocument(ctx context.Context, client dynamic.Interface, document controllerbackend.Document) error {
	writable := controllerBackendResource(client, document.GVR, document.Object.GetNamespace())
	existing, err := writable.Get(ctx, document.Object.GetName(), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		// The install command pre-creates the two registration documents and
		// this identity has no ConfigMap create (ADR-051, KOSD-C-116), so a
		// missing document is not something a round can repair. Say so once
		// instead of retrying a write the API server refuses forever.
		if document.GVR.Resource == "configmaps" {
			// Nothing to record and nothing to withdraw: the document the
			// installation never created stays absent rather than being
			// recreated by an identity that may not.
			if emptyRegistration(document.Object) {
				return nil
			}
			return fmt.Errorf("%s %s is missing; re-run the installation to recreate it", document.GVR.Resource, document.Object.GetName())
		}
		if _, err := writable.Create(ctx, document.Object.DeepCopy(), metav1.CreateOptions{FieldManager: InstallerServiceAccount}); err != nil {
			return fmt.Errorf("create %s %s: %w", document.GVR.Resource, document.Object.GetName(), err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("read %s %s: %w", document.GVR.Resource, document.Object.GetName(), err)
	}
	updated := document.Object.DeepCopy()
	carryServerFields(existing, updated)
	if sameObjectShape(existing, updated) {
		return nil
	}
	updated.SetResourceVersion(existing.GetResourceVersion())
	if _, err := writable.Update(ctx, updated, metav1.UpdateOptions{FieldManager: InstallerServiceAccount}); err != nil {
		return fmt.Errorf("update %s %s: %w", document.GVR.Resource, document.Object.GetName(), err)
	}
	return nil
}

// carryServerFields copies the fields the API server assigns and refuses to
// change into the rendered object, so an update replaces the installation's
// shape without rewriting an address.
func carryServerFields(existing, updated *unstructured.Unstructured) {
	if updated.GetKind() != "Service" {
		return
	}
	for _, field := range []string{"clusterIP", "clusterIPs", "ipFamilies", "ipFamilyPolicy", "healthCheckNodePort"} {
		value, found, err := unstructured.NestedFieldNoCopy(existing.Object, "spec", field)
		if err != nil || !found {
			continue
		}
		if _, rendered, _ := unstructured.NestedFieldNoCopy(updated.Object, "spec", field); rendered {
			continue
		}
		_ = unstructured.SetNestedField(updated.Object, value, "spec", field)
	}
}

// sameObjectShape reports whether the stored object already carries the
// rendered shape, ignoring the metadata and status the server maintains.
func sameObjectShape(existing, updated *unstructured.Unstructured) bool {
	left := existing.DeepCopy()
	right := updated.DeepCopy()
	for _, object := range []*unstructured.Unstructured{left, right} {
		unstructured.RemoveNestedField(object.Object, "status")
		unstructured.RemoveNestedField(object.Object, "metadata", "uid")
		unstructured.RemoveNestedField(object.Object, "metadata", "resourceVersion")
		unstructured.RemoveNestedField(object.Object, "metadata", "generation")
		unstructured.RemoveNestedField(object.Object, "metadata", "managedFields")
		unstructured.RemoveNestedField(object.Object, "metadata", "selfLink")
		if object.GetKind() == "Deployment" {
			// The deployment controller owns this revision stamp; it is not
			// part of the shape the installation rendered.
			annotations := object.GetAnnotations()
			delete(annotations, "deployment.kubernetes.io/revision")
			object.SetAnnotations(annotations)
		}
		stripServerNulls(object.Object)
	}
	return reflect.DeepEqual(left.Object, right.Object)
}

// stripServerNulls drops the nulls and timestamps the API server fills in, so a
// stored object round-trips to the shape the installation rendered.
func stripServerNulls(value any) {
	switch typed := value.(type) {
	case map[string]any:
		for key, item := range typed {
			if item == nil || key == "creationTimestamp" {
				delete(typed, key)
				continue
			}
			stripServerNulls(item)
		}
	case []any:
		for _, item := range typed {
			stripServerNulls(item)
		}
	}
}

// controllerBackendResource resolves the client of one object, namespaced when
// the manifest carries a namespace.
func controllerBackendResource(client dynamic.Interface, gvr schema.GroupVersionResource, namespace string) dynamic.ResourceInterface {
	if namespace == "" {
		return client.Resource(gvr)
	}
	return client.Resource(gvr).Namespace(namespace)
}

// revokeControllerBackendObjects withdraws the backend objects of this install
// instance that this round no longer renders: a component disabled, removed or
// narrowed loses its workload, identity, certificate and grants (KOSD-C-111).
//
// Selection is by the backend label and the install instance label. The ADR-051
// grant gives the installation identity no list on Secrets, Roles or
// ClusterRoles, so those objects are addressed by the names a backend account
// implies and read back before deletion; only Deployments and ServiceAccounts
// are listed, which their grant allows (KOSD-C-115).
func revokeControllerBackendObjects(ctx context.Context, client dynamic.Interface, options ControllerBackendOptions, install string, step controllerBackendStep) error {
	namespace := options.Namespace
	accounts := map[string]bool{}
	for account := range step.accounts {
		accounts[account] = true
	}
	for account := range step.known {
		accounts[account] = true
	}
	// Deployments and ServiceAccounts are the two backend resources the
	// installation may list, and both carry the account name; they recover a
	// backend whose binding document is gone.
	for _, gvr := range []schema.GroupVersionResource{
		{Group: "apps", Version: "v1", Resource: "deployments"},
		{Version: "v1", Resource: "serviceaccounts"},
	} {
		list, err := client.Resource(gvr).Namespace(namespace).List(ctx, metav1.ListOptions{
			LabelSelector: controllerbackend.ControllerBackendLabel + "=true",
		})
		if err != nil {
			return fmt.Errorf("list controller backend %s: %w", gvr.Resource, err)
		}
		for index := range list.Items {
			object := &list.Items[index]
			if belongsToInstall(object, install) {
				accounts[object.GetName()] = true
			}
		}
	}
	grantNamespaces := append([]string{namespace}, options.Applications...)
	for account := range accounts {
		if step.held[account] {
			continue
		}
		candidates := []objectKey{
			{resource: "deployments", namespace: namespace, name: account},
			{resource: "services", namespace: namespace, name: account},
			{resource: "serviceaccounts", namespace: namespace, name: account},
			{resource: "secrets", namespace: namespace, name: account + "-client"},
			{resource: "clusterroles", name: account},
			{resource: "clusterrolebindings", name: account},
		}
		for _, grantNamespace := range grantNamespaces {
			candidates = append(candidates,
				objectKey{resource: "roles", namespace: grantNamespace, name: account},
				objectKey{resource: "rolebindings", namespace: grantNamespace, name: account},
			)
		}
		for _, candidate := range candidates {
			if step.desired[candidate] {
				continue
			}
			if err := revokeControllerBackendObject(ctx, client, install, candidate); err != nil {
				return err
			}
		}
	}
	return nil
}

// revokeControllerBackendObject deletes one named backend object when it exists
// and belongs to this install instance. Reading it first is what keeps an
// object another writer owns, or another instance's object of the same name,
// from being deleted.
func revokeControllerBackendObject(ctx context.Context, client dynamic.Interface, install string, key objectKey) error {
	gvr := controllerBackendGVR(key.resource)
	writable := controllerBackendResource(client, gvr, key.namespace)
	object, err := writable.Get(ctx, key.name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read controller backend %s %s/%s: %w", key.resource, key.namespace, key.name, err)
	}
	if object.GetLabels()[controllerbackend.ControllerBackendLabel] != "true" || !belongsToInstall(object, install) {
		return nil
	}
	return deleteObject(ctx, client, gvr, key.namespace, key.name)
}

// controllerBackendGVR resolves the resource one revoked object lives under.
func controllerBackendGVR(resource string) schema.GroupVersionResource {
	switch resource {
	case "deployments":
		return schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: resource}
	case "roles", "rolebindings", "clusterroles", "clusterrolebindings":
		return schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: resource}
	}
	return schema.GroupVersionResource{Version: "v1", Resource: resource}
}

// belongsToInstall reports whether a labelled object is this install
// instance's. An object written before the instance label existed is treated
// as this instance's, which is how the install command's existing objects are
// revoked with the loop's (KOSD-C-115).
func belongsToInstall(object *unstructured.Unstructured, install string) bool {
	value, found := object.GetLabels()[controllerbackend.InstallLabel]
	return !found || value == "" || value == install
}

// deleteObject removes one object, treating an object already gone as success
// so a repeated round converges.
func deleteObject(ctx context.Context, client dynamic.Interface, gvr schema.GroupVersionResource, namespace, name string) error {
	if err := controllerBackendResource(client, gvr, namespace).Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete controller backend %s %s/%s: %w", gvr.Resource, namespace, name, err)
	}
	return nil
}

// emptyRegistration reports whether a registration document carries no entry.
func emptyRegistration(object *unstructured.Unstructured) bool {
	data, found, err := unstructured.NestedStringMap(object.Object, "data")
	if err != nil || !found {
		return false
	}
	for _, encoded := range data {
		if trimmed := strings.TrimSpace(encoded); trimmed != "" && trimmed != "[]" {
			return false
		}
	}
	return true
}
