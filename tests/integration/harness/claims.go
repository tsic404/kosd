package harness

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// BindControlPlaneClaims stands in for the cluster's storage provisioner while
// run executes. envtest starts no controller manager, so the state claim an
// installation creates would stay pending and the C-15 window would never
// settle; a cluster with a provisioner binds the claim before that window
// closes, and this helper produces the same observable state.
func (c *Cluster) BindControlPlaneClaims(t *testing.T, run func()) {
	t.Helper()
	claims := c.Dynamic.Resource(schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"})
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			list, err := claims.List(ctx, metav1.ListOptions{LabelSelector: markers.ManagedBy + "=" + write.ManagedByValue})
			cancel()
			if err != nil {
				continue
			}
			for index := range list.Items {
				claim := &list.Items[index]
				if phase, _, _ := unstructured.NestedString(claim.Object, "status", "phase"); phase == "Bound" {
					continue
				}
				claim.Object["status"] = map[string]any{"phase": "Bound"}
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				_, _ = claims.Namespace(claim.GetNamespace()).UpdateStatus(ctx, claim, metav1.UpdateOptions{})
				cancel()
			}
		}
	}()
	defer func() {
		close(stop)
		<-done
	}()
	run()
}
