package controlplane

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

func failurePlaceholder(annotations map[string]string) *unstructured.Unstructured {
	metadata := map[string]any{
		"name": "accepted-entry", "namespace": "kos-system", "uid": "entry-uid", "resourceVersion": "7",
	}
	if len(annotations) > 0 {
		values := map[string]any{}
		for key, value := range annotations {
			values[key] = value
		}
		metadata["annotations"] = values
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "desktop.kos.tsic.top/v1",
		"kind":       "DesktopEntry",
		"metadata":   metadata,
	}}
}

func TestExtensionWrite__SkipsFailureProjectionOnATerminalSuccess(t *testing.T) {
	writer := &fakeExtensionWriter{}
	server := extensionServer(writer)
	placeholder := failurePlaceholder(map[string]string{WriteSuccessAnnotation: "true"})
	recorder := server.dynamic.(*writeRecorder)
	recorder.setCurrent(placeholder)
	server.source = &fakeSource{objects: []ObservedObject{{Object: placeholder.Object}}}

	projected := server.projectFailure(context.Background(), extensionDesired("accepted-entry"),
		"entry-uid", "7", "result-1", &Error{Code: CodeReferenceRefused, Message: "引用被拒绝"})
	if projected {
		t.Fatal("projectFailure claimed to record a failure beside an existing success terminal")
	}
	if len(writer.writes) != 0 {
		t.Fatalf("executor writes = %d, want none over a success terminal", len(writer.writes))
	}
}

func TestExtensionWrite__SkipsFailureProjectionOverAnotherFailureResult(t *testing.T) {
	writer := &fakeExtensionWriter{}
	server := extensionServer(writer)
	placeholder := failurePlaceholder(map[string]string{
		WriteFailureAnnotation:       CodeWriteFailed,
		WriteFailureResultAnnotation: "other-result",
	})
	recorder := server.dynamic.(*writeRecorder)
	recorder.setCurrent(placeholder)
	server.source = &fakeSource{objects: []ObservedObject{{Object: placeholder.Object}}}

	projected := server.projectFailure(context.Background(), extensionDesired("accepted-entry"),
		"entry-uid", "7", "result-1", &Error{Code: CodeReferenceRefused, Message: "引用被拒绝"})
	if projected {
		t.Fatal("projectFailure overwrote a different failure result")
	}
	if len(writer.writes) != 0 {
		t.Fatalf("executor writes = %d, want none over a different failure result", len(writer.writes))
	}
}

func TestExtensionWrite__KeepsTheIdempotentFailureProjection(t *testing.T) {
	writer := &fakeExtensionWriter{}
	server := extensionServer(writer)
	placeholder := failurePlaceholder(map[string]string{
		WriteFailureAnnotation:       CodeReferenceRefused,
		WriteFailureResultAnnotation: "result-1",
	})
	recorder := server.dynamic.(*writeRecorder)
	recorder.setCurrent(placeholder)
	server.source = &fakeSource{objects: []ObservedObject{{Object: placeholder.Object}}}

	projected := server.projectFailure(context.Background(), extensionDesired("accepted-entry"),
		"entry-uid", "7", "result-1", &Error{Code: CodeReferenceRefused, Message: "引用被拒绝"})
	if !projected {
		t.Fatal("projectFailure did not recognise its own retained failure result")
	}
	if len(writer.writes) != 0 {
		t.Fatalf("executor writes = %d, want none for the retained failure result", len(writer.writes))
	}
}

func TestExtensionWrite__FailureProjectionCarriesTheReadVersionAsPrecondition(t *testing.T) {
	writer := &fakeExtensionWriter{}
	server := extensionServer(writer)
	placeholder := failurePlaceholder(nil)
	recorder := server.dynamic.(*writeRecorder)
	recorder.setCurrent(placeholder)
	server.source = &fakeSource{objects: []ObservedObject{{Object: placeholder.Object}}}
	writer.onSubmit = func(write ExtensionWrite, _ types.UID) {
		if write.Verb != VerbFailure {
			return
		}
		annotated := placeholder.DeepCopy()
		annotated.SetAnnotations(map[string]string{WriteFailureAnnotation: write.Failure})
		recorder.setCurrent(annotated)
	}

	server.recordFailure(context.Background(), extensionDesired("accepted-entry"), "entry-uid",
		&Error{Code: CodeReferenceRefused, Message: "引用被拒绝"})
	if len(writer.writes) != 1 {
		t.Fatalf("executor writes = %d, want one failure projection", len(writer.writes))
	}
	write := writer.writes[0]
	if write.PlaceholderUID != "entry-uid" || write.PlaceholderResourceVersion != "7" {
		t.Fatalf("failure write preconditions = uid %q rv %q, want entry-uid/7",
			write.PlaceholderUID, write.PlaceholderResourceVersion)
	}
}
