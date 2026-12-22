package controlplane

import (
	"context"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/write"
)

const nonDefaultInstallationNamespace = "ops-system"

// TestReinstallAction__writesTheActionRecordInTheInstallationNamespace covers
// KOSD-C-102's action records: the control plane writes the one-shot record
// into the installation's own namespace, not into kos-system.
func TestReinstallAction__writesTheActionRecordInTheInstallationNamespace(t *testing.T) {
	stored := storedActionApplication("uid-1", app.PhaseReady,
		map[string]any{"replicas": int64(2)}, nil)
	client := seededDynamic(t, stored)
	server := actionServer(t, client, func(config *Config) {
		config.Namespace = nonDefaultInstallationNamespace
	}, stored)

	actionAnswer(t, sendAction(t, server, map[string]any{
		"kind": "Application", "namespace": "default", "name": "web", "action": app.ActionReinstall,
	}))

	ctx := context.Background()
	name := app.ActionRecordName("uid-1", app.ActionReinstall)
	if _, err := client.Resource(configMapType.GVR()).Namespace(nonDefaultInstallationNamespace).
		Get(ctx, name, metav1.GetOptions{}); err != nil {
		t.Fatalf("read the action record in %s: %v", nonDefaultInstallationNamespace, err)
	}
	if _, err := client.Resource(configMapType.GVR()).Namespace(api.SystemNamespace).
		Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the action record was also written into %s (err %v)", api.SystemNamespace, err)
	}
}

// TestComponentRelease__writesTheReleaseRecordInTheInstallationNamespace
// covers KOSD-C-102 and KOSD-C-116: the accepted release record lands in the
// installation namespace the kernel reads it from.
func TestComponentRelease__writesTheReleaseRecordInTheInstallationNamespace(t *testing.T) {
	stored := coverSystemComponent("comp-uid")
	client := seededDynamic(t, stored)
	judge := &coverReleaseJudge{verdict: ComponentReleaseVerdict{Accepted: true}}
	server := actionServer(t, client, func(config *Config) {
		config.Namespace = nonDefaultInstallationNamespace
		config.ComponentRelease = judge
	}, stored)

	answer := actionAnswer(t, sendAction(t, server, coverReleaseBody(nil)))
	if answer.Ref == nil || answer.Ref.Namespace != nonDefaultInstallationNamespace {
		t.Fatalf("release ref = %+v, want the record in %s", answer.Ref, nonDefaultInstallationNamespace)
	}

	ctx := context.Background()
	name := write.ComponentReleaseRecord("comp-uid")
	if _, err := client.Resource(configMapType.GVR()).Namespace(nonDefaultInstallationNamespace).
		Get(ctx, name, metav1.GetOptions{}); err != nil {
		t.Fatalf("read the release record in %s: %v", nonDefaultInstallationNamespace, err)
	}
	if _, err := client.Resource(configMapType.GVR()).Namespace(api.SystemNamespace).
		Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the release record was also written into %s (err %v)", api.SystemNamespace, err)
	}
}
