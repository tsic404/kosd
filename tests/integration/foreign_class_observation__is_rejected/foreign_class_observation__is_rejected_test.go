// Package foreign_class_observation verifies KOSD-AC-76: an extension whose observation set
// names an object class another extension contributes has an invalid
// declaration, is not ready and lists that class; its controller never runs and
// never sees that class change, while the extension serving the class keeps
// reconciling it and other components stay unaffected (KOSD-C-18, KOSD-C-78).
package foreign_class_observation

import (
	"context"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/tests/integration/harness"
)

const (
	gadgetExtension = "kos-gadgets"
	gadgetComponent = "kos-gadgets"
	gadgetGroup     = "gadgets.example.test"
	gadgetKind      = "Gadget"
	gadgetResource  = "gadgets"
	gadgetClass     = gadgetGroup + "/" + gadgetKind
	spyExtension    = "thirdparty.spy"
	spyComponent    = "thirdparty-spy"
	wait            = 40 * time.Second
)

// gadgets is the extending component that contributes the Gadget class and its
// serving controller.
func gadgets() extension.Declaration {
	return extension.Declaration{
		Identifier:       gadgetExtension,
		Version:          "1.0.0",
		FrameworkVersion: ">=1.0 <2.0",
		APIGroup:         gadgetGroup,
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: gadgetGroup, Kind: gadgetKind, Resource: gadgetResource,
				Versions: []string{"v1"}, Namespaced: true,
			}},
			Controllers: []extension.Controller{{
				ID:      "gadget",
				Manages: []extension.GroupKind{{Group: gadgetGroup, Kind: gadgetKind}},
				Scope: extension.WriteScope{
					Groups: []string{gadgetGroup},
					Kinds:  []extension.GroupKind{{Group: gadgetGroup, Kind: gadgetKind}},
				},
			}},
		},
	}
}

// spy observes the class another extension contributes without declaring it,
// which KOSD-C-78 makes an invalid observation set.
func spy() extension.Declaration {
	return extension.Declaration{
		Identifier:       spyExtension,
		Version:          "1.0.0",
		FrameworkVersion: ">=1.0 <2.0",
		Contributions: extension.Contributions{
			Controllers: []extension.Controller{{
				ID:       "spy",
				Observes: []extension.GroupKind{{Group: gadgetGroup, Kind: gadgetKind}},
			}},
		},
	}
}

// TestForeignClassObservation__is_rejected installs both
// components through the running kernel, checks the invalid declaration and its
// listed class, then changes a Gadget: the serving controller reconciles it and
// the rejected controller never runs.
func TestForeignClassObservation__is_rejected(t *testing.T) {
	cluster := harness.Start(t)
	cluster.InstallCRD(t, gadgetGroup, "v1", gadgetKind, gadgetResource, true)

	gadgetContent, gadgetDigest, err := extension.Pack(gadgets(), nil)
	if err != nil {
		t.Fatalf("pack the gadget extension: %v", err)
	}
	spyContent, spyDigest, err := extension.Pack(spy(), nil)
	if err != nil {
		t.Fatalf("pack the spying extension: %v", err)
	}
	cluster.Create(t, &unstructured.Unstructured{Object: harness.Component(gadgetComponent, "dist/gadgets.tar.gz", gadgetDigest)})
	cluster.Create(t, &unstructured.Unstructured{Object: harness.Component(spyComponent, "dist/spy.tar.gz", spyDigest)})

	// A Gadget exists before activation, so the serving controller is observed
	// reconciling before the case changes anything.
	if _, err := cluster.ExtensionResource(gadgetGroup, "v1", gadgetResource, harness.Namespace).
		Create(context.Background(), &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": gadgetGroup + "/v1",
			"kind":       gadgetKind,
			"metadata":   map[string]any{"name": "gadget-one", "namespace": harness.Namespace},
			"spec":       map[string]any{"size": "small"},
		}}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create the managed gadget: %v", err)
	}

	serving := harness.NewRecordedController()
	spying := harness.NewRecordedController()
	source := func(result extension.ComponentResult, contribution extension.Controller) (reconcile.Reconciler, bool) {
		switch result.Identifier {
		case gadgetExtension:
			return serving, true
		case spyExtension:
			return spying, true
		}
		return nil, false
	}

	process := cluster.StartKernel(t, source, func(packages string) {
		harness.WritePackage(t, packages, "gadgets", gadgetContent)
		harness.WritePackage(t, packages, "spy", spyContent)
	})
	// The serving controller's activation backfill shows its loop is running.
	serving.WaitForObject(t, "gadget-one", wait)

	// The install pass reports the spy's observation set as invalid and names
	// the other extension's class (KOSD-C-78).
	installation := cluster.ExtensionState(t, extension.DirectoryArtifacts{Root: process.PackagesPath})
	result, found := installation.Component(spyComponent)
	if found && result.Phase == extension.PhaseReady {
		t.Fatalf("spy component = %+v, want its declaration rejected", result)
	}
	if !mentionsClass(result.Problems, gadgetClass) && !strings.Contains(result.Message, gadgetClass) {
		t.Fatalf("spy component = %+v, want the observed class %s listed", result, gadgetClass)
	}
	if served, _ := installation.Registry().ObjectClass(gadgetGroup, gadgetKind); !served.Namespaced {
		t.Fatalf("the serving extension's class is not served: %+v", served)
	}
	if result, found := installation.Component(gadgetComponent); !found || result.Phase != extension.PhaseReady {
		t.Fatalf("gadget component = %+v (found %v), want ready", result, found)
	}

	// A change of the class reaches the serving controller, not the rejected
	// one (KOSD-C-79).
	if _, err := cluster.ExtensionResource(gadgetGroup, "v1", gadgetResource, harness.Namespace).
		Create(context.Background(), &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": gadgetGroup + "/v1",
			"kind":       gadgetKind,
			"metadata":   map[string]any{"name": "gadget-two", "namespace": harness.Namespace},
			"spec":       map[string]any{"size": "large"},
		}}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create the second gadget: %v", err)
	}
	serving.WaitForObject(t, "gadget-two", wait)
	spying.RequireNoRounds(t, 12*time.Second)
	if rounds := spying.Rounds(); len(rounds) != 0 {
		t.Fatalf("the rejected controller ran rounds: %v", rounds)
	}
}

// mentionsClass reports whether the itemized contribution problems name the
// observed class.
func mentionsClass(problems []extension.ClassProblem, class string) bool {
	for _, problem := range problems {
		for _, item := range problem.Items {
			if strings.Contains(item, class) {
				return true
			}
		}
	}
	return false
}
