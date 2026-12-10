package main

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	authv1 "k8s.io/api/authentication/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

// withoutClusterConfiguration removes the Pod service environment, so the
// missing-configuration cases assert the isolated error path instead of
// depending on the runner not being a Kubernetes Pod (KOSD-C-112).
func withoutClusterConfiguration(t *testing.T) {
	t.Helper()
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
}

// TestRun__RefusesAnUnknownFlagBeforeTouchingTheCluster pins the flag contract
// the Deployment passes: an argument the process does not know fails before any
// client is built, so a typo cannot surface as a half-started process
// (KOSD-C-03, KOSD-C-112).
func TestRun__RefusesAnUnknownFlagBeforeTouchingTheCluster(t *testing.T) {
	previous := os.Args
	t.Cleanup(func() { os.Args = previous })
	os.Args = []string{"kos-control-plane", "--no-such-flag"}

	err := run()
	if err == nil || !strings.Contains(err.Error(), "parse flags") {
		t.Fatalf("run() error = %v, want the flag refusal", err)
	}
}

// TestRun__ReportsTheMissingClusterConfiguration pins that a deployment
// without a mounted kubeconfig stops with the configuration error instead of
// serving an empty process (KOSD-C-112).
func TestRun__ReportsTheMissingClusterConfiguration(t *testing.T) {
	withoutClusterConfiguration(t)
	previous := os.Args
	t.Cleanup(func() { os.Args = previous })
	os.Args = []string{"kos-control-plane", "-database", t.TempDir() + "/kos.db"}

	err := run()
	if err == nil || !strings.Contains(err.Error(), "in-cluster configuration") {
		t.Fatalf("run() error = %v, want the missing in-cluster configuration", err)
	}
}

// TestAuthorizeReads__RefusesAnUnknownFlag pins the separate process's flag
// contract: the read-grant controller never starts on an argument it does not
// know (KOSD-C-04).
func TestAuthorizeReads__RefusesAnUnknownFlag(t *testing.T) {
	err := runAuthorizeReads([]string{"--no-such-flag"})
	if err == nil || !strings.Contains(err.Error(), "flag provided but not defined") {
		t.Fatalf("runAuthorizeReads() error = %v, want the flag refusal", err)
	}
}

// TestAuthorizeReads__ReportsTheMissingClusterConfiguration pins that the
// read-grant controller reports the missing identity instead of running
// without a client (KOSD-C-04).
func TestAuthorizeReads__ReportsTheMissingClusterConfiguration(t *testing.T) {
	withoutClusterConfiguration(t)
	err := runAuthorizeReads(nil)
	if err == nil || !strings.Contains(err.Error(), "in-cluster config") {
		t.Fatalf("runAuthorizeReads() error = %v, want the missing in-cluster configuration", err)
	}
}

// TestWriteExecutor__RequiresACallerAccount pins ADR-048's only admitted
// caller: an executor without --caller-account refuses to start rather than
// accepting every token (KOSD-C-103).
func TestWriteExecutor__RequiresACallerAccount(t *testing.T) {
	err := runWriteExecutor([]string{"--database", t.TempDir() + "/kos.db"})
	if err == nil || !strings.Contains(err.Error(), "needs --caller-account") {
		t.Fatalf("runWriteExecutor() error = %v, want the caller-account refusal", err)
	}
}

// TestWriteExecutor__ReportsTheMissingClusterConfiguration pins that a
// configured executor still stops on the missing cluster identity before it
// reads any session (KOSD-C-103).
func TestWriteExecutor__ReportsTheMissingClusterConfiguration(t *testing.T) {
	withoutClusterConfiguration(t)
	err := runWriteExecutor([]string{
		"--caller-account", "system:serviceaccount:kos-system:kos-control-plane",
		"--database", t.TempDir() + "/kos.db",
	})
	if err == nil || !strings.Contains(err.Error(), "in-cluster config") {
		t.Fatalf("runWriteExecutor() error = %v, want the missing in-cluster configuration", err)
	}
}

// TestTokenReviewer__ReturnsTheAuthenticatedUsername pins the positive caller
// check: the executor admits the identity the API server authenticated
// (KOSD-C-103).
func TestTokenReviewer__ReturnsTheAuthenticatedUsername(t *testing.T) {
	client := k8sfake.NewSimpleClientset()
	client.PrependReactor("create", "tokenreviews", func(action clienttesting.Action) (bool, runtime.Object, error) {
		review := action.(clienttesting.CreateAction).GetObject().(*authv1.TokenReview)
		answered := review.DeepCopy()
		answered.Status.Authenticated = true
		answered.Status.User.Username = "system:serviceaccount:kos-system:kos-control-plane"
		return true, answered, nil
	})

	username, err := tokenReviewer{client: client}.VerifyCaller(context.Background(), "token")
	if err != nil {
		t.Fatalf("VerifyCaller() error = %v", err)
	}
	if username != "system:serviceaccount:kos-system:kos-control-plane" {
		t.Fatalf("username = %q, want the reviewed service account", username)
	}
}

// TestTokenReviewer__RefusesAnUnauthenticatedToken pins the negative caller
// check: an unauthenticated token never becomes a caller identity (KOSD-C-103).
func TestTokenReviewer__RefusesAnUnauthenticatedToken(t *testing.T) {
	client := k8sfake.NewSimpleClientset()
	client.PrependReactor("create", "tokenreviews", func(action clienttesting.Action) (bool, runtime.Object, error) {
		review := action.(clienttesting.CreateAction).GetObject().(*authv1.TokenReview)
		return true, review.DeepCopy(), nil
	})

	_, err := tokenReviewer{client: client}.VerifyCaller(context.Background(), "token")
	if err == nil || !strings.Contains(err.Error(), "not authenticated") {
		t.Fatalf("VerifyCaller() error = %v, want the unauthenticated refusal", err)
	}
}

// TestTokenReviewer__ReturnsTheReviewError pins that a failed review is not
// mistaken for a verified caller: the executor refuses and names the cause
// (KOSD-C-103).
func TestTokenReviewer__ReturnsTheReviewError(t *testing.T) {
	client := k8sfake.NewSimpleClientset()
	client.PrependReactor("create", "tokenreviews", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("review unavailable")
	})

	_, err := tokenReviewer{client: client}.VerifyCaller(context.Background(), "token")
	if err == nil || !strings.Contains(err.Error(), "review unavailable") {
		t.Fatalf("VerifyCaller() error = %v, want the review failure", err)
	}
}

// TestRepeatedFlag__CollectsAndJoinsValues pins the repeatable namespace flag
// the executors accept: each value is kept and rendered comma-separated
// (KOSD-C-103).
func TestRepeatedFlag__CollectsAndJoinsValues(t *testing.T) {
	var flag repeatedFlag
	if err := flag.Set("apps"); err != nil {
		t.Fatalf("Set() error = %v", err)
	}
	if err := flag.Set("tools"); err != nil {
		t.Fatalf("Set() error = %v", err)
	}
	if got := flag.String(); got != "apps,tools" {
		t.Fatalf("String() = %q, want both namespaces", got)
	}
}
