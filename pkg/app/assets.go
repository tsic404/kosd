package app

import (
	"context"
	"errors"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/state"
	"github.com/tsic404/kosd/pkg/windowrouting"
)

// assetPlan is the C-130 splitter injection and AppAssetsReady decision of one
// application reconcile round.
type assetPlan struct {
	active            bool
	preserveWorkloads bool
	condition         metav1.Condition
	requeueAfter      time.Duration
}

// prepareAssetWorkloads applies KOSD-C-130's splitter environment injection
// to rendered workloads of a same-origin window application and computes its
// AppAssetsReady condition. Applications outside the same-origin window scope
// are untouched.
func (c *Controller) prepareAssetWorkloads(ctx context.Context, application *v1beta1.Application, objects []*unstructured.Unstructured, now time.Time) assetPlan {
	workloads := podTemplateWorkloads(objects)
	annotated := annotatedSplitterWorkloads(workloads)
	active := len(annotated) > 0
	if !active && c.windowClaims != nil && application.UID != "" {
		if claims, err := c.windowClaims.Read(ctx); err == nil {
			active = applicationBoundInClaims(claims, string(application.UID))
		}
	}
	if !active {
		return assetPlan{}
	}

	var (
		routing       windowrouting.Routing
		configValid   bool
		configInvalid bool
		configReason  string
		readFailed    bool
	)
	if c.windowRouting == nil {
		configInvalid = true
		configReason = "window routing config reader is not configured"
	} else {
		read, err := c.windowRouting.Read(ctx)
		switch {
		case err == nil:
			routing = read
			configValid = true
		case errors.Is(err, windowrouting.ErrRoutingMissing) || errors.Is(err, windowrouting.ErrRoutingInvalid):
			configInvalid = true
			configReason = err.Error()
		default:
			readFailed = true
		}
	}

	targets := annotated
	if len(targets) == 0 {
		targets = workloads
	}

	var splitterErr error
	if !readFailed {
		if len(targets) == 0 {
			splitterErr = fmt.Errorf("no workload declares pod template annotation %s", windowrouting.SplitterPodAnnotation)
		} else {
			values := windowrouting.SplitterValues{}
			if configValid {
				values = windowrouting.SplitterValues{
					Upstream:      routing.AssetUpstream,
					UpstreamCA:    routing.AssetUpstreamCA,
					ConfigUID:     routing.UID,
					ConfigVersion: routing.ResourceVersion,
				}
			}
			for _, workload := range targets {
				podTemplate, found, _ := unstructured.NestedMap(workload.Object, "spec", "template")
				if !found {
					splitterErr = fmt.Errorf("workload %s/%s has no spec.template", workload.GetKind(), workload.GetName())
					break
				}
				if err := windowrouting.InjectSplitterEnv(podTemplate, values); err != nil {
					splitterErr = err
					break
				}
				_ = unstructured.SetNestedMap(workload.Object, podTemplate, "spec", "template")
			}
		}
	}

	var (
		observation    windowrouting.AssetObservation
		hasObservation bool
	)
	if c.assetObserver != nil {
		observation, hasObservation = c.assetObserver.Latest(application.Spec.Namespace, application.Name)
	}

	outcome := windowrouting.EvaluateAssetReadiness(windowrouting.AssetReadinessInput{
		ConfigValid:    configValid,
		ConfigInvalid:  configInvalid,
		ConfigReason:   configReason,
		SplitterErr:    splitterErr,
		Routing:        routing,
		Observation:    observation,
		HasObservation: hasObservation,
		Now:            now,
	})
	return assetPlan{
		active:            true,
		preserveWorkloads: readFailed,
		condition: state.Condition(
			windowrouting.ConditionAppAssetsReady,
			outcome.Status,
			application.Generation,
			outcome.Reason,
			outcome.Message,
		),
		requeueAfter: outcome.RequeueAfter,
	}
}

// applyAssetPlan merges any workload-preservation skip entries and records the
// AppAssetsReady condition without affecting phase, Health or Reconciled.
func (p assetPlan) skipMap(base map[string]bool, objects []*unstructured.Unstructured) map[string]bool {
	if !p.preserveWorkloads {
		return base
	}
	merged := make(map[string]bool, len(base)+len(objects))
	for key, value := range base {
		merged[key] = value
	}
	for _, object := range podTemplateWorkloads(objects) {
		merged[identityOfRef(objectRefOf(object))] = true
	}
	return merged
}

func (p assetPlan) applyCondition(status *v1beta1.ApplicationStatus) {
	if !p.active {
		return
	}
	status.Conditions = state.Set(status.Conditions, p.condition)
}

func (p assetPlan) resync(defaultInterval time.Duration) time.Duration {
	if p.active && p.requeueAfter > 0 && p.requeueAfter < defaultInterval {
		return p.requeueAfter
	}
	return defaultInterval
}

func podTemplateWorkloads(objects []*unstructured.Unstructured) []*unstructured.Unstructured {
	var workloads []*unstructured.Unstructured
	for _, object := range objects {
		if workloadKinds[object.GetKind()] {
			workloads = append(workloads, object)
		}
	}
	return workloads
}

func annotatedSplitterWorkloads(workloads []*unstructured.Unstructured) []*unstructured.Unstructured {
	var matched []*unstructured.Unstructured
	for _, workload := range workloads {
		annotations, found, _ := unstructured.NestedStringMap(workload.Object, "spec", "template", "metadata", "annotations")
		if !found {
			continue
		}
		if _, ok := annotations[windowrouting.SplitterPodAnnotation]; ok {
			matched = append(matched, workload)
		}
	}
	return matched
}

func applicationBoundInClaims(claims windowrouting.OriginClaims, appUID string) bool {
	if appUID == "" {
		return false
	}
	for _, claim := range claims.Claims {
		if claim.Binding != nil && claim.Binding.ApplicationUID == appUID {
			return true
		}
	}
	return false
}

// stripAssetEnv removes the controller-managed splitter environment from one
// converged manifest set so the live splitter values are not read as drift
// against the package render (KOSD-C-130).
func (c *Controller) stripAssetEnv(ctx context.Context, application *v1beta1.Application, objects []*unstructured.Unstructured) {
	workloads := podTemplateWorkloads(objects)
	if len(workloads) == 0 {
		return
	}
	if !c.isSameOriginWindow(ctx, application, workloads) {
		return
	}
	for _, workload := range workloads {
		podTemplate, found, _ := unstructured.NestedMap(workload.Object, "spec", "template")
		if !found {
			continue
		}
		if err := windowrouting.StripSplitterEnv(podTemplate); err != nil {
			continue
		}
		_ = unstructured.SetNestedMap(workload.Object, podTemplate, "spec", "template")
	}
}

// isSameOriginWindow reports whether one application is within the C-130
// same-origin window scope: its rendered workloads carry the splitter annotation
// or its origin claims bind the application.
func (c *Controller) isSameOriginWindow(ctx context.Context, application *v1beta1.Application, workloads []*unstructured.Unstructured) bool {
	if len(annotatedSplitterWorkloads(workloads)) > 0 {
		return true
	}
	if c.windowClaims == nil || application.UID == "" {
		return false
	}
	claims, err := c.windowClaims.Read(ctx)
	if err != nil {
		return false
	}
	return applicationBoundInClaims(claims, string(application.UID))
}
