package kernel

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	discoveryfake "k8s.io/client-go/discovery/fake"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/degrade"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/pkg/write"
	"github.com/tsic404/kosd/pkg/writeexec"
)

// TestWebhookEndpoint__serves_no_endpoint_when_the_process_is_given_no_address
// covers KOSD-TC-198: a deployment that configures no reference admission
// address writes no admission configuration and runs no listener.
func TestWebhookEndpoint__serves_no_endpoint_when_the_process_is_given_no_address(t *testing.T) {
	endpoint, certificate, err := webhookEndpoint("", "", "")
	if err != nil {
		t.Fatalf("no address = %v, want no endpoint", err)
	}
	if endpoint.URL != "" || endpoint.Service != nil || endpoint.CABundle != nil {
		t.Fatalf("endpoint = %+v, want the zero endpoint", endpoint)
	}
	if certificate != nil {
		t.Fatal("an endpoint with no address minted a serving certificate")
	}
	if webhookOf(endpoint) != nil {
		t.Fatal("the install pass was handed an endpoint the process does not serve")
	}
}

// TestWebhookEndpoint__publishes_a_service_and_a_token_path covers KOSD-TC-198
// and C-99/C-100: a deployment publishes the in-cluster Service and only the
// certificate of this process, with an unguessable path segment.
func TestWebhookEndpoint__publishes_a_service_and_a_token_path(t *testing.T) {
	endpoint, certificate, err := webhookEndpoint(":8443", "", "kos-system/kos-webhook:443")
	if err != nil {
		t.Fatalf("build the service endpoint: %v", err)
	}
	if endpoint.Service == nil {
		t.Fatal("the endpoint carries no Service reference")
	}
	if endpoint.Service.Namespace != "kos-system" || endpoint.Service.Name != "kos-webhook" || endpoint.Service.Port != 443 {
		t.Fatalf("service = %+v, want kos-system/kos-webhook:443", endpoint.Service)
	}
	if !strings.HasPrefix(endpoint.Service.Path, reference.WebhookPath+"/") {
		t.Fatalf("path = %q, want the admission route plus a token", endpoint.Service.Path)
	}
	if len(strings.TrimPrefix(endpoint.Service.Path, reference.WebhookPath+"/")) < 32 {
		t.Fatalf("path = %q, want an unguessable token segment", endpoint.Service.Path)
	}
	if len(endpoint.CABundle) == 0 {
		t.Fatal("the endpoint carries no CA bundle the running kernel can trust")
	}
	if certificate == nil {
		t.Fatal("a served endpoint was built without its serving certificate")
	}
	if webhookOf(endpoint) == nil {
		t.Fatal("the install pass was not handed the published endpoint")
	}
}

// TestWebhookEndpoint__service_reference_serves_its_published_path covers
// KOSD-TC-198 and KOSD-C-99/C-100: the standard deployment publishes a Service
// reference, and the running kernel calls the path in Service.Path. That call
// must reach the judgement rather than be refused by the endpoint itself.
func TestWebhookEndpoint__service_reference_serves_its_published_path(t *testing.T) {
	endpoint, _, err := webhookEndpoint(":8443", "", "kos-system/kos-control-plane:9443")
	if err != nil {
		t.Fatalf("build the service endpoint: %v", err)
	}
	handler := reference.NewService(&reference.Service{Endpoint: endpoint}).AdmissionHandler()
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, endpoint.Service.Path, nil))
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("the published Service path answered %d, want the handler's 400", recorder.Code)
	}
}

// TestWebhookEndpoint__publishes_a_url_only_endpoint covers KOSD-TC-198's other
// shape: an operator-supplied URL is used verbatim, and the endpoint needs one
// when the process serves a listener.
func TestWebhookEndpoint__publishes_a_url_only_endpoint(t *testing.T) {
	endpoint, certificate, err := webhookEndpoint(":8443", "https://kos.example.test/", "")
	if err != nil {
		t.Fatalf("build the URL endpoint: %v", err)
	}
	if !strings.HasPrefix(endpoint.URL, "https://kos.example.test"+reference.WebhookPath+"/") {
		t.Fatalf("URL = %q, want the public URL plus the admission route", endpoint.URL)
	}
	if certificate == nil || len(endpoint.CABundle) == 0 {
		t.Fatal("the URL endpoint was built without its serving certificate and bundle")
	}
	if _, _, err := webhookEndpoint(":8443", "", ""); err == nil {
		t.Fatal("a served endpoint without a URL or Service was accepted")
	}
	if _, _, err := webhookEndpoint(":8443", "://not-a-url", ""); err == nil {
		t.Fatal("an unparsable public URL was accepted")
	}
	if _, _, err := webhookEndpoint(":8443", "", "kos-webhook:443"); err == nil {
		t.Fatal("a Service reference without a namespace was accepted")
	}
}

// TestParseWebhookService__refuses_an_unusable_reference covers KOSD-TC-198 and
// C-100's
// namespace/name:port form: a deployment typo fails the start instead of
// publishing a configuration no running kernel can reach.
func TestParseWebhookService__refuses_an_unusable_reference(t *testing.T) {
	for _, value := range []string{
		"kos-webhook",
		"kos-system/kos-webhook",
		"kos-system/:443",
		"/kos-webhook:443",
		"kos-system/kos-webhook:0",
		"kos-system/kos-webhook:70000",
		"kos-system/kos-webhook:https",
	} {
		if _, err := parseWebhookService(value); err == nil {
			t.Errorf("service %q was accepted", value)
		}
	}
	service, err := parseWebhookService("kos-system/kos-webhook:8443")
	if err != nil {
		t.Fatalf("parse a valid reference: %v", err)
	}
	if service.Namespace != "kos-system" || service.Name != "kos-webhook" || service.Port != 8443 {
		t.Fatalf("service = %+v, want kos-system/kos-webhook:8443", service)
	}
}

// TestResourcesOf__maps_every_kernel_kind_and_the_discovered_native_kinds covers
// KOSD-TC-35's write path assembly (C-04): the writer resolves the ten kernel
// kinds from the model and the native kinds from discovery, skipping
// subresources.
func TestResourcesOf__maps_every_kernel_kind_and_the_discovered_native_kinds(t *testing.T) {
	discovery := &discoveryfake.FakeDiscovery{Fake: &clienttesting.Fake{Resources: []*metav1.APIResourceList{
		{
			GroupVersion: "v1",
			APIResources: []metav1.APIResource{
				{Name: "services", Kind: "Service", Namespaced: true},
				{Name: "pods/log", Kind: "Pod"},
			},
		},
		{
			GroupVersion: "apps/v1",
			APIResources: []metav1.APIResource{{Name: "deployments", Kind: "Deployment", Namespaced: true}},
		},
	}}}
	resources := resourcesOf(discovery)
	for _, kind := range api.Kinds() {
		name, ok := api.ResourceName(kind)
		if !ok {
			t.Fatalf("api.ResourceName(%q) is unknown", kind)
		}
		if got := resources[schema.GroupKind{Group: api.Group, Kind: kind}]; got != name {
			t.Errorf("kernel kind %s maps to %q, want %q", kind, got, name)
		}
	}
	if got := resources[schema.GroupKind{Kind: "Service"}]; got != "services" {
		t.Fatalf("discovered Service = %q, want services", got)
	}
	if got := resources[schema.GroupKind{Group: "apps", Kind: "Deployment"}]; got != "deployments" {
		t.Fatalf("discovered Deployment = %q, want deployments", got)
	}
	if _, found := resources[schema.GroupKind{Kind: "Pod"}]; found {
		t.Fatal("a subresource's parent kind was mapped from discovery")
	}
	if len(resources) != len(api.Kinds())+2 {
		t.Fatalf("resources = %d entries, want the %d kernel kinds plus two discovered", len(resources), len(api.Kinds()))
	}
}

// TestResourcesOf__maps_discovered_rbac_kinds covers a rendered template whose
// namespaced Role and RoleBinding authorize its own workload (C-04, C-32).
func TestResourcesOf__maps_discovered_rbac_kinds(t *testing.T) {
	discovery := &discoveryfake.FakeDiscovery{Fake: &clienttesting.Fake{Resources: []*metav1.APIResourceList{
		{
			GroupVersion: "rbac.authorization.k8s.io/v1",
			APIResources: []metav1.APIResource{
				{Name: "roles", Kind: "Role", Namespaced: true},
				{Name: "rolebindings", Kind: "RoleBinding", Namespaced: true},
			},
		},
	}}}
	resources := resourcesOf(discovery)
	if got := resources[schema.GroupKind{Group: "rbac.authorization.k8s.io", Kind: "Role"}]; got != "roles" {
		t.Fatalf("discovered Role = %q, want roles", got)
	}
	if got := resources[schema.GroupKind{Group: "rbac.authorization.k8s.io", Kind: "RoleBinding"}]; got != "rolebindings" {
		t.Fatalf("discovered RoleBinding = %q, want rolebindings", got)
	}
}

// TestExtensionWriterClient__uses_the_deployment_identity covers KOSD-TC-199 and
// C-104: without an executor URL extension writes stay on this process's
// identity, and a configured URL names the executor with a token file.
func TestExtensionWriterClient__uses_the_deployment_identity(t *testing.T) {
	writer, err := extensionWriterClient(Options{})
	if err != nil || writer != nil {
		t.Fatalf("no executor URL = %v (%v), want the control plane's own identity", writer, err)
	}
	writer, err = extensionWriterClient(Options{
		ExtensionWriterURL:      "http://executor.kos-system.svc:8080/",
		ServiceAccountTokenFile: "/var/run/secrets/kosd/token",
	})
	if err != nil {
		t.Fatalf("build the executor client: %v", err)
	}
	client, ok := writer.(*writeexec.Client)
	if !ok {
		t.Fatalf("writer = %T, want the executor client", writer)
	}
	if client.URL != "http://executor.kos-system.svc:8080" {
		t.Fatalf("URL = %q, want the trailing slash trimmed", client.URL)
	}
	if client.CallerTokenFile != "/var/run/secrets/kosd/token" {
		t.Fatalf("caller token file = %q, want the deployment's file", client.CallerTokenFile)
	}
	if _, _, _, ok := client.Session(context.Background()); ok {
		t.Fatal("an unauthenticated context reported a verified session")
	}
}

// TestProcessBanner__shows_the_degradation_notice covers KOSD-TC-199's process
// assembly (C-56): the page shell
// reads the process-wide degradation state, so a read-only cluster shows its
// banner and a healthy one shows none.
func TestProcessBanner__shows_the_degradation_notice(t *testing.T) {
	state := &degrade.Static{}
	banner := processBanner{state: state}
	if notice := banner.Banner(); notice != nil {
		t.Fatalf("healthy banner = %+v, want none", notice)
	}
	state.EnterReadOnly("the API server refused writes", time.Now())
	notice := banner.Banner()
	if notice == nil {
		t.Fatal("the read-only state showed no banner")
	}
	if notice.Kind != degrade.NoticeReadOnly {
		t.Fatalf("notice kind = %q, want %q", notice.Kind, degrade.NoticeReadOnly)
	}
	if notice.Message == "" || notice.Reason != "the API server refused writes" {
		t.Fatalf("notice = %+v, want its message and the cause", notice)
	}
}

// TestProjection__serves_the_baseline_contract_before_the_first_install covers
// KOSD-TC-38 / KOSD-AC-19 and KOSD-TC-199 (C-28/C-09): the surfaces answer before any install pass finished with the
// distribution's baseline capability set, and every derived read reports "not
// served" instead of a panic or a stale contribution.
func TestProjection__serves_the_baseline_contract_before_the_first_install(t *testing.T) {
	projection := NewProjection()
	if projection.Registry() != nil {
		t.Fatal("a fresh projection serves a registry")
	}
	if _, ok := projection.ObjectClass("widgets.example.test", "Widget"); ok {
		t.Fatal("a fresh projection serves an object class")
	}
	if _, ok := projection.InstallOf("widgets.example.test", "Widget"); ok {
		t.Fatal("a fresh projection names an install")
	}
	if settings := projection.Settings(); len(settings) != 0 {
		t.Fatalf("settings = %v, want none", settings)
	}
	if projection.IsActive("widgets") {
		t.Fatal("a fresh projection reports an active component")
	}
	if _, ok := projection.Setting("id"); ok {
		t.Fatal("a fresh projection serves a setting")
	}
	if pages := projection.Pages(); len(pages) != 0 {
		t.Fatalf("pages = %v, want none", pages)
	}
	if _, ok := projection.PageFor("id", write.RoleMember); ok {
		t.Fatal("a fresh projection serves a page")
	}
	if apps := projection.Apps(); len(apps) != 0 {
		t.Fatalf("apps = %v, want none", apps)
	}
	if sources := projection.CatalogueSources(); len(sources) != 0 {
		t.Fatalf("catalogue sources = %v, want none", sources)
	}
	// The baseline capability set is the distribution's, not a declaration: it
	// is served even when no component is installed (C-09).
	served := map[string]bool{}
	for _, capability := range projection.Capabilities() {
		served[capability.Name] = true
	}
	if !served["storage.volume"] || !served["network.http-endpoint"] {
		t.Fatalf("baseline capabilities = %v, want storage.volume and network.http-endpoint", served)
	}
	if _, ok := projection.PreferenceKeys("widgets"); ok {
		t.Fatal("a fresh projection serves preference keys")
	}
	if _, ok := projection.DeclaredBy("widgets.example.test", "Widget"); ok {
		t.Fatal("a fresh projection declares a class")
	}
	if _, ok := projection.ObjectWriters("widgets.example.test", "Widget"); ok {
		t.Fatal("a fresh projection allocates writers")
	}
	if reads := projection.ReadScopes("widgets"); len(reads) != 0 {
		t.Fatalf("read scopes = %v, want none", reads)
	}
	if _, ok := projection.AppInstall("widgets", "shop"); ok {
		t.Fatal("a fresh projection names an application install")
	}
	if _, ok := projection.AppOrigin("widgets", "shop"); ok {
		t.Fatal("a fresh projection names an application origin")
	}
	if _, ok := projection.AppInstance("widgets", "shop"); ok {
		t.Fatal("a fresh projection names an install instance")
	}
}

// TestProjection__runs_the_observer_after_each_pass covers KOSD-TC-199's process
// assembly (C-28/C-86): a finished
// pass replaces the projection and then runs the derived-artifact callback, which
// reads the projection the pass just published.
func TestProjection__runs_the_observer_after_each_pass(t *testing.T) {
	projection := NewProjection()
	published := 0
	projection.ObservePublish(func() {
		published++
		if projection.Registry() != nil {
			t.Error("the observer read a registry the pass did not publish")
		}
	})
	projection.Publish(nil)
	if published != 1 {
		t.Fatalf("observer ran %d times, want once per pass", published)
	}
	projection.Publish(nil)
	if published != 2 {
		t.Fatalf("observer ran %d times, want once per pass", published)
	}
	projection.ObservePublish(nil)
	projection.Publish(nil)
	if published != 2 {
		t.Fatalf("observer ran after it was disabled: %d", published)
	}
}

// TestKernelLoops__registers_every_contract_subject covers KOSD-TC-199's process
// assembly (C-03): the process
// hosts one reconcile loop per kernel subject that has a writer, so every
// contract subject is actually observed and none is missing from the assembly.
func TestKernelLoops__registers_every_contract_subject(t *testing.T) {
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{})
	loops, err := newKernelLoops(loopConfig{
		Dynamic:    client,
		Writer:     &write.Writer{Dynamic: client},
		Projection: NewProjection(),
	})
	if err != nil {
		t.Fatalf("assemble the kernel loops: %v", err)
	}
	want := []string{"Application", "Volume", "Endpoint", "BackupPolicy", "RestoreJob", "VolumeMigration", "Provider"}
	if len(loops.loops) != len(want) {
		t.Fatalf("kernel loops = %d, want the %d contract subjects", len(loops.loops), len(want))
	}
	observed := map[string]bool{}
	for _, observer := range loops.observers {
		observed[observer.kind] = true
	}
	for _, kind := range want {
		if !observed[kind] {
			t.Errorf("no observer is registered for %s", kind)
		}
	}
}

// TestReferenceResolver__resolves_kernel_classes_and_refuses_the_rest covers
// KOSD-TC-191/195's gate wiring (C-98): a kernel class resolves through the kind
// table, an extension class needs the projection, and neither is guessed.
func TestReferenceResolver__resolves_kernel_classes_and_refuses_the_rest(t *testing.T) {
	resolver := referenceResolver{projection: NewProjection()}
	resource, ok := resolver.Resource(api.Group, "Application")
	if !ok || resource.Resource != "applications" || resource.Version != v1beta1.GroupVersion.Version {
		t.Fatalf("kernel Application resolves to %+v (%v), want the served applications resource", resource, ok)
	}
	if _, ok := resolver.Resource("", "Pod"); ok {
		t.Fatal("a kind outside the kernel model resolved to a resource")
	}
	if _, ok := resolver.Resource("widgets.example.test", "Widget"); ok {
		t.Fatal("an uninstalled extension class resolved to a resource")
	}
	if _, ok := resolver.Class("widgets.example.test", "Widget"); ok {
		t.Fatal("an uninstalled extension class resolved a declaration")
	}
	if _, ok := (referenceResolver{}).Class(api.Group, "Application"); ok {
		t.Fatal("a resolver with no projection served a class")
	}
}

// TestMemberSource__lists_the_accounts_the_page_shows covers SETTINGS-C-1 as the
// KOSD-TC-199 process assembles it: the page member list reads the control-plane
// accounts and carries role, state and creation time.
func TestMemberSource__lists_the_accounts_the_page_shows(t *testing.T) {
	ctx := context.Background()
	store, err := identity.Open(ctx, identity.OpenOptions{Path: filepath.Join(t.TempDir(), "kos.db")})
	if err != nil {
		t.Fatalf("open the control-plane database: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	created := time.Now().UTC().Truncate(time.Millisecond)
	for _, user := range []identity.User{
		{ID: "id-owner", AccountID: "account-owner", Username: "owner", Role: write.RoleOwner, CreatedAt: created},
		{ID: "id-member", AccountID: "account-alice", Username: "alice", Role: write.RoleMember, Disabled: true, MustChangePassword: true, CreatedAt: created.Add(time.Minute)},
	} {
		if err := store.CreateUser(ctx, user); err != nil {
			t.Fatalf("create account %s: %v", user.Username, err)
		}
	}
	accounts, err := memberSource{store: store}.ListAccounts(ctx)
	if err != nil {
		t.Fatalf("list the page members: %v", err)
	}
	if len(accounts) != 2 {
		t.Fatalf("accounts = %+v, want two", accounts)
	}
	if accounts[0].Username != "alice" || accounts[0].Role != write.RoleMember || !accounts[0].Disabled || !accounts[0].MustChangePassword {
		t.Fatalf("member account = %+v, want alice's role and state", accounts[0])
	}
	if accounts[1].Username != "owner" || accounts[1].Role != write.RoleOwner || accounts[1].CreatedAt.IsZero() {
		t.Fatalf("owner account = %+v, want the owner's role and creation time", accounts[1])
	}
}

// TestFirstOwnerName__is_empty_until_an_owner_exists covers KOSD-TC-199's
// restore preflight input: an installation without its first Owner leaves the
// exemption off, which is the conservative direction.
func TestFirstOwnerName__is_empty_until_an_owner_exists(t *testing.T) {
	ctx := context.Background()
	store, err := identity.Open(ctx, identity.OpenOptions{Path: filepath.Join(t.TempDir(), "kos.db")})
	if err != nil {
		t.Fatalf("open the control-plane database: %v", err)
	}
	if owner := firstOwnerName(ctx, store); owner != "" {
		t.Fatalf("owner = %q before the first account, want empty", owner)
	}
	if err := store.CreateUser(ctx, identity.User{
		ID: "id-owner", AccountID: "account-owner", Username: "owner", Role: write.RoleOwner, CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("create the first owner: %v", err)
	}
	if owner := firstOwnerName(ctx, store); owner != "owner" {
		t.Fatalf("owner = %q, want the delivered owner", owner)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close the control-plane database: %v", err)
	}
	if owner := firstOwnerName(ctx, store); owner != "" {
		t.Fatalf("owner = %q from a closed database, want empty", owner)
	}
}

// TestStart__reports_a_missing_cluster_configuration covers KOSD-TC-199: the
// deployable entry point refuses to start without a cluster configuration
// instead of serving a process with no write path.
func TestStart__reports_a_missing_cluster_configuration(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// No kubeconfig and no in-cluster environment: the configuration read fails.
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	process, err := Start(ctx, Options{DatabasePath: filepath.Join(t.TempDir(), "kos.db")})
	if err == nil {
		if process != nil {
			process.Close()
		}
		t.Fatal("the process started without a cluster configuration")
	}
	if !strings.Contains(err.Error(), "in-cluster configuration") {
		t.Fatalf("error = %v, want the cluster configuration failure", err)
	}
}
