// Package legacy_removal_executor verifies against a real API server that the
// extension executor writes legacy-removal terminal annotations and reclaims
// placeholders with the write-only grant KOSD-C-103 gives it: create, update,
// patch and delete, no get/list/watch.
package legacy_removal_executor

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/legacyremoval"
	"github.com/tsic404/kosd/pkg/write"
	"github.com/tsic404/kosd/pkg/writeexec"
	"github.com/tsic404/kosd/tests/integration/harness"
)

const (
	group         = legacyremoval.DesktopEntryGroup
	version       = "v1"
	kind          = legacyremoval.DesktopEntryKind
	resource      = legacyremoval.DesktopEntryResource
	callerAccount = "system:serviceaccount:kos-system:kos-control-plane"
)

var desktopEntries = schema.GroupVersionResource{Group: group, Version: version, Resource: resource}

type fixedSessions struct {
	stored identity.StoredSession
}

func (f fixedSessions) Session(context.Context, string) (identity.StoredSession, error) {
	return f.stored, nil
}

type fixedCaller string

func (c fixedCaller) VerifyCaller(context.Context, string) (string, error) {
	return string(c), nil
}

func component() extension.InstalledComponent {
	return extension.InstalledComponent{
		Name:   "kos-dashboard",
		UID:    "component-uid-1",
		Phase:  extension.PhaseReady,
		Digest: "sha256:abc",
		Loaded: extension.Loaded{
			Identifier: "kos-dashboard",
			Contributions: extension.Contributions{ObjectClasses: []extension.ObjectClass{{
				Group: group, Kind: kind, Resource: resource,
				Versions: []string{version}, Namespaced: true,
			}}},
			Permissions: []extension.Permission{{
				Contribution:  kind,
				ObjectWriters: extension.RoleSet{write.RoleOwner},
			}},
		},
	}
}

func placeholderName(suffix string) string {
	return legacyremoval.PlaceholderPrefix + "00000000-0000-4000-8000-" + suffix
}

func placeholderRequest(verb writeexec.Verb, name string) writeexec.Request {
	return writeexec.Request{
		Verb:        verb,
		SessionHash: "session-hash-1",
		Username:    "owner",
		Role:        string(write.RoleOwner),
		AccountID:   "account-1",
		Extension:   "kos-dashboard",
		InstallUID:  "component-uid-1",
		Declaration: "sha256:abc",
		Group:       group,
		Version:     version,
		Kind:        kind,
		Resource:    resource,
		Namespaced:  true,
		Namespace:   api.SystemNamespace,
		Name:        name,
	}
}

func call(t *testing.T, server *writeexec.Server, request writeexec.Request) (int, map[string]any) {
	t.Helper()
	request.Seal()
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatalf("encode request: %v", err)
	}
	httpRequest := httptest.NewRequest(http.MethodPost, writeexec.Path, bytes.NewReader(body))
	httpRequest.Header.Set("Authorization", "Bearer caller-token")
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, httpRequest)
	var answer map[string]any
	_ = json.Unmarshal(recorder.Body.Bytes(), &answer)
	return recorder.Code, answer
}

func TestLegacyRemovalExecutor__RecordsTerminalsWithWriteOnlyGrant(t *testing.T) {
	cluster := harness.Start(t)
	cluster.InstallCRD(t, group, version, kind, resource, true)
	ctx := context.Background()

	executorAccount := extension.WriteExecutorServiceAccount
	executorUser := harness.ServiceAccountUser(api.SystemNamespace, executorAccount)
	if _, err := cluster.Kube.CoreV1().ServiceAccounts(api.SystemNamespace).Create(ctx, &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{Name: executorAccount, Namespace: api.SystemNamespace},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create executor service account: %v", err)
	}
	if _, err := cluster.Kube.RbacV1().Roles(api.SystemNamespace).Create(ctx, &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: "kos-writer-kos-dashboard", Namespace: api.SystemNamespace},
		Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{group},
			Resources: []string{resource},
			Verbs:     []string{"create", "update", "delete", "patch"},
		}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create write-only role: %v", err)
	}
	if _, err := cluster.Kube.RbacV1().RoleBindings(api.SystemNamespace).Create(ctx, &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "kos-writer-kos-dashboard", Namespace: api.SystemNamespace},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName, Kind: "Role", Name: "kos-writer-kos-dashboard",
		},
		Subjects: []rbacv1.Subject{{
			Kind: "ServiceAccount", Name: executorAccount, Namespace: api.SystemNamespace,
		}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create write-only role binding: %v", err)
	}

	executorDynamic := cluster.DynamicAs(t, executorUser)
	// The grant carries no read verb: a get as the executor is forbidden,
	// which is exactly what the previous executor-side Get hit.
	if _, err := executorDynamic.Resource(desktopEntries).Namespace(api.SystemNamespace).Get(ctx,
		placeholderName("000000000001"), metav1.GetOptions{}); !apierrors.IsForbidden(err) {
		t.Fatalf("executor get error = %v, want forbidden (the grant has no read verb)", err)
	}

	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	server := &writeexec.Server{
		Dynamic: executorDynamic,
		Sessions: fixedSessions{stored: identity.StoredSession{
			Username: "owner", AccountID: "account-1", Role: write.RoleOwner,
			IdleExpiresAt: now.Add(time.Hour), AbsoluteExpiresAt: now.Add(24 * time.Hour),
		}},
		Components: func(context.Context) ([]extension.InstalledComponent, error) {
			return []extension.InstalledComponent{component()}, nil
		},
		Caller:        fixedCaller(callerAccount),
		CallerAccount: callerAccount,
		Namespaces:    []string{api.SystemNamespace},
		Now:           func() time.Time { return now },
	}
	admin := cluster.Dynamic.Resource(desktopEntries).Namespace(api.SystemNamespace)

	// Placeholder create, success terminal and reclaim all succeed under the
	// write-only grant, without any read by the executor.
	name := placeholderName("000000000001")
	status, answer := call(t, server, placeholderRequest(writeexec.VerbPlaceholderCreate, name))
	if status != http.StatusOK {
		t.Fatalf("placeholder create = %d %v, want 200", status, answer)
	}
	uid, _ := answer["uid"].(string)
	rv, _ := answer["resourceVersion"].(string)
	if uid == "" || rv == "" {
		t.Fatalf("placeholder create answer = %v, want uid and resourceVersion", answer)
	}

	success := placeholderRequest(writeexec.VerbSuccess, name)
	success.Placeholder = name
	success.PlaceholderUID = uid
	success.PlaceholderResourceVersion = rv
	if status, answer := call(t, server, success); status != http.StatusOK {
		t.Fatalf("success terminal with write-only grant = %d %v, want 200", status, answer)
	}
	annotated, err := admin.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read success placeholder: %v", err)
	}
	if annotated.GetAnnotations()[legacyremoval.WriteSuccessAnnotation] != "true" {
		t.Fatalf("success annotations = %v", annotated.GetAnnotations())
	}

	// The API server enforces the preconditions the trusted entry relied on.
	stale := placeholderRequest(writeexec.VerbSuccess, name)
	stale.Placeholder = name
	stale.PlaceholderUID = uid
	stale.PlaceholderResourceVersion = rv
	if status, answer := call(t, server, stale); status != http.StatusConflict {
		t.Fatalf("stale success terminal = %d %v, want 409 conflict", status, answer)
	}
	wrongUID := placeholderRequest(writeexec.VerbSuccess, name)
	wrongUID.Placeholder = name
	wrongUID.PlaceholderUID = "different-uid"
	wrongUID.PlaceholderResourceVersion = annotated.GetResourceVersion()
	if status, answer := call(t, server, wrongUID); status != http.StatusUnprocessableEntity {
		t.Fatalf("wrong-UID success terminal = %d %v, want 422 invalid", status, answer)
	}

	reclaim := placeholderRequest(writeexec.VerbPlaceholderReclaim, name)
	reclaim.Name = name
	reclaim.UID = uid
	reclaim.ResourceVersion = annotated.GetResourceVersion()
	if status, answer := call(t, server, reclaim); status != http.StatusOK {
		t.Fatalf("reclaim with write-only grant = %d %v, want 200", status, answer)
	}
	if _, err := admin.Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("reclaimed placeholder get error = %v, want not found", err)
	}

	// A failure terminal also records with the same write-only grant, and a
	// stale reclaim precondition cannot remove the placeholder.
	failedName := placeholderName("000000000002")
	status, answer = call(t, server, placeholderRequest(writeexec.VerbPlaceholderCreate, failedName))
	if status != http.StatusOK {
		t.Fatalf("second placeholder create = %d %v, want 200", status, answer)
	}
	failedUID, _ := answer["uid"].(string)
	failedRV, _ := answer["resourceVersion"].(string)
	failure := placeholderRequest(writeexec.VerbFailure, failedName)
	failure.Placeholder = failedName
	failure.PlaceholderUID = failedUID
	failure.PlaceholderResourceVersion = failedRV
	failure.Failure = legacyremoval.CodeTargetChanged
	if status, answer := call(t, server, failure); status != http.StatusOK {
		t.Fatalf("failure terminal with write-only grant = %d %v, want 200", status, answer)
	}
	failed, err := admin.Get(ctx, failedName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read failed placeholder: %v", err)
	}
	if failed.GetAnnotations()[legacyremoval.WriteFailureAnnotation] != legacyremoval.CodeTargetChanged {
		t.Fatalf("failure annotations = %v", failed.GetAnnotations())
	}
	staleReclaim := placeholderRequest(writeexec.VerbPlaceholderReclaim, failedName)
	staleReclaim.Name = failedName
	staleReclaim.UID = failedUID
	staleReclaim.ResourceVersion = failedRV
	if status, answer := call(t, server, staleReclaim); status != http.StatusConflict {
		t.Fatalf("stale reclaim = %d %v, want 409 conflict", status, answer)
	}
	if _, err := admin.Get(ctx, failedName, metav1.GetOptions{}); err != nil {
		t.Fatalf("failed placeholder disappeared after a stale reclaim: %v", err)
	}
}
