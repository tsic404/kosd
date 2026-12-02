package harness

import (
	"context"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// WaitForReferenceGate blocks until the cluster's admission configuration
// refuses a reference introduction at the class's declared path. The install
// pass writes the configuration; the API server loads it asynchronously, so a
// case that measures the gate waits here instead of racing it.
func (c *Cluster) WaitForReferenceGate(t *testing.T, group, version, plural, namespace, name string, body map[string]any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	resource := c.ExtensionResource(group, version, plural, namespace)
	Eventually(t, 20*time.Second, "the reference gate to take effect", func() bool {
		object := &unstructured.Unstructured{Object: body}
		object.SetName(name)
		if _, err := resource.Create(ctx, object, metav1.CreateOptions{}); err == nil {
			// The configuration had not reached admission yet; remove the canary
			// and measure again.
			_ = resource.Delete(ctx, name, metav1.DeleteOptions{})
			return false
		} else if !strings.Contains(err.Error(), "admission webhook") && !apierrors.IsInvalid(err) && !apierrors.IsBadRequest(err) {
			t.Fatalf("the canary write failed for another reason than admission: %v", err)
		}
		return true
	})
}
