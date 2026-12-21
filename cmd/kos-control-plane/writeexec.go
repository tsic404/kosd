package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	authv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/install"
	"github.com/tsic404/kosd/pkg/writeexec"
)

// runWriteExecutor runs the installation's extension executor: a process with
// its own identity that verifies bound user writes and submits them (ADR-048).
// It reads the control-plane database read-only and the package directory
// read-only, so it can verify a session and a declaration without the power to
// mint either (KOSD-C-103, KOSD-C-104).
func runWriteExecutor(args []string) error {
	set := flag.NewFlagSet("write-executor", flag.ContinueOnError)
	address := set.String("address", ":9444", "write listen address")
	namespace := set.String("namespace", api.SystemNamespace, "namespace the installation wrote")
	packages := set.String("packages", install.PackageDirectory, "directory the installed components' packages are read from")
	database := set.String("database", install.DatabasePath, "path of the control-plane database this executor reads read-only")
	outcomeStore := set.String("outcome-store", "", "file retaining executor write outcomes across replacements; defaults next to the database")
	callerAccount := set.String("caller-account", "", "the only identity admitted as the caller")
	var applications repeatedFlag
	set.Var(&applications, "application", "application namespace approved for extension writes; repeatable")
	if err := set.Parse(args); err != nil {
		return err
	}
	if *callerAccount == "" {
		return errors.New("write-executor needs --caller-account: the control plane's service account")
	}
	config, err := rest.InClusterConfig()
	if err != nil {
		return fmt.Errorf("read the in-cluster config: %w", err)
	}
	dynamicClient, err := dynamic.NewForConfig(config)
	if err != nil {
		return fmt.Errorf("build the dynamic client: %w", err)
	}
	kubeClient, err := kubernetes.NewForConfig(config)
	if err != nil {
		return fmt.Errorf("build the kubernetes client: %w", err)
	}
	store, err := identity.OpenReadOnly(context.Background(), *database)
	if err != nil {
		return fmt.Errorf("open the control-plane database read-only: %w", err)
	}
	defer store.Close()
	outcomePath := *outcomeStore
	if outcomePath == "" {
		outcomePath = filepath.Join(filepath.Dir(*database), "write-outcomes.json")
	}
	outcomes, err := writeexec.NewFileOutcomeStore(outcomePath)
	if err != nil {
		return fmt.Errorf("open the executor outcome store: %w", err)
	}
	artifacts := extension.DirectoryArtifacts{Root: *packages}
	namespaces := append([]string{*namespace}, applications...)
	executor := &writeexec.Server{
		Dynamic:  dynamicClient,
		Sessions: store,
		Components: func(ctx context.Context) ([]extension.InstalledComponent, error) {
			return extension.InstalledComponents(ctx, dynamicClient, artifacts)
		},
		Caller:        tokenReviewer{client: kubeClient},
		CallerAccount: *callerAccount,
		Namespaces:    namespaces,
		Outcomes:      outcomes,
		Log:           slog.Default(),
	}
	mux := http.NewServeMux()
	mux.Handle(writeexec.Path, executor)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	server := &http.Server{
		Addr:              *address,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	slog.Info("kos-extension-writer started", "address", *address, "namespaces", namespaces)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// tokenReviewer authenticates one caller token as the running kernel.
type tokenReviewer struct {
	client kubernetes.Interface
}

// VerifyCaller reads the identity behind one bearer token.
func (t tokenReviewer) VerifyCaller(ctx context.Context, token string) (string, error) {
	review, err := t.client.AuthenticationV1().TokenReviews().Create(ctx, &authv1.TokenReview{
		Spec: authv1.TokenReviewSpec{Token: token},
	}, metav1.CreateOptions{})
	if err != nil {
		return "", err
	}
	if !review.Status.Authenticated {
		return "", errors.New("the caller token is not authenticated")
	}
	return review.Status.User.Username, nil
}
