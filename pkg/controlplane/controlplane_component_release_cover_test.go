package controlplane

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/write"
)

// coverReleaseJudge is the ComponentRelease seam of the release cases: it
// answers one fixed verdict and remembers the names it judged (KOSD-C-102).
type coverReleaseJudge struct {
	verdict ComponentReleaseVerdict
	err     error
	names   []string
}

// JudgeRelease implements ComponentRelease.
func (j *coverReleaseJudge) JudgeRelease(_ context.Context, name string) (ComponentReleaseVerdict, error) {
	j.names = append(j.names, name)
	return j.verdict, j.err
}

// coverSystemComponent is one stored system component the release path reads.
func coverSystemComponent(uid string) *unstructured.Unstructured {
	metadata := map[string]any{"name": "terminal"}
	if uid != "" {
		metadata["uid"] = uid
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kos.tsic.top/v1beta1",
		"kind":       "SystemComponent",
		"metadata":   metadata,
	}}
}

// coverReleaseBody is one release action body.
func coverReleaseBody(mutate func(map[string]any)) map[string]any {
	body := map[string]any{
		"kind":   "SystemComponent",
		"name":   "terminal",
		"action": write.ComponentReleaseAction,
	}
	if mutate != nil {
		mutate(body)
	}
	return body
}

// TestComponentRelease__recordsTheOneShotReleaseAndRepeatsIdempotently covers
// KOSD-C-102: an accepted release writes the KOS record once, and a repeated
// request adopts the record instead of writing a second one.
func TestComponentRelease__recordsTheOneShotReleaseAndRepeatsIdempotently(t *testing.T) {
	stored := coverSystemComponent("comp-uid")
	client := seededDynamic(t, stored)
	judge := &coverReleaseJudge{verdict: ComponentReleaseVerdict{Accepted: true}}
	server := actionServer(t, client, func(config *Config) {
		config.ComponentRelease = judge
	}, stored)

	recorder := sendAction(t, server, coverReleaseBody(nil))
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("release = %d %s, want 202", recorder.Code, recorder.Body)
	}
	answer := actionAnswer(t, recorder)
	if answer.Idempotent {
		t.Fatalf("the first release reported idempotent: %+v", answer)
	}
	if answer.Ref == nil || answer.Ref.Kind != "ConfigMap" || answer.Ref.Namespace != api.SystemNamespace {
		t.Fatalf("release ref = %+v, want the KOS ConfigMap", answer.Ref)
	}
	if len(judge.names) != 1 || judge.names[0] != "terminal" {
		t.Fatalf("judged names = %v, want terminal", judge.names)
	}
	recordName := write.ComponentReleaseRecord("comp-uid")
	record, err := client.Resource(configMapType.GVR()).Namespace(api.SystemNamespace).
		Get(context.Background(), recordName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the release record: %v", err)
	}
	if got := textIn(record.Object, "data", write.ComponentReleaseDataKey); got != "terminal" {
		t.Fatalf("record component = %q, want terminal", got)
	}

	repeat := sendAction(t, server, coverReleaseBody(nil))
	if repeat.Code != http.StatusAccepted {
		t.Fatalf("repeated release = %d %s, want 202", repeat.Code, repeat.Body)
	}
	if !actionAnswer(t, repeat).Idempotent {
		t.Fatal("the repeated release wrote a second record instead of adopting the first")
	}
}

// TestComponentRelease__refusesEachBlockedStateWithItsOwnReason covers
// KOSD-C-102: the four blocked states and an unknown one are never merged into
// one answer.
func TestComponentRelease__refusesEachBlockedStateWithItsOwnReason(t *testing.T) {
	cases := []struct {
		name     string
		verdict  ComponentReleaseVerdict
		status   int
		contains string
	}{
		{
			name:     "not found",
			verdict:  ComponentReleaseVerdict{Reason: ReleaseRefusedNotFound},
			status:   http.StatusNotFound,
			contains: "不存在",
		},
		{
			name:     "not deleting",
			verdict:  ComponentReleaseVerdict{Reason: ReleaseRefusedNotDeleting},
			status:   http.StatusBadRequest,
			contains: "删除尚未发起",
		},
		{
			name:     "declaration readable",
			verdict:  ComponentReleaseVerdict{Reason: ReleaseRefusedReadable},
			status:   http.StatusBadRequest,
			contains: "保留语义",
		},
		{
			name: "dependents",
			verdict: ComponentReleaseVerdict{Reason: ReleaseRefusedDependents, Dependents: []ObjectRef{
				{Group: api.Group, Kind: "Application", Namespace: "default", Name: "shop"},
			}},
			status:   http.StatusBadRequest,
			contains: "Application/default/shop",
		},
		{
			name:     "unknown state",
			verdict:  ComponentReleaseVerdict{Reason: "something-new"},
			status:   http.StatusBadRequest,
			contains: "阻塞状态未知",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			stored := coverSystemComponent("comp-uid")
			server := actionServer(t, seededDynamic(t, stored), func(config *Config) {
				config.ComponentRelease = &coverReleaseJudge{verdict: testCase.verdict}
			}, stored)
			recorder := sendAction(t, server, coverReleaseBody(nil))
			if recorder.Code != testCase.status {
				t.Fatalf("release = %d %s, want %d", recorder.Code, recorder.Body, testCase.status)
			}
			failure := routingFailure(t, recorder)
			if !strings.Contains(failure.Message, testCase.contains) {
				t.Fatalf("message = %q, want it to mention %q", failure.Message, testCase.contains)
			}
			records, err := server.dynamic.Resource(configMapType.GVR()).Namespace(api.SystemNamespace).
				List(context.Background(), metav1.ListOptions{})
			if err != nil {
				t.Fatalf("list release records: %v", err)
			}
			if len(records.Items) != 0 {
				t.Fatalf("a refused release wrote %d records", len(records.Items))
			}
		})
	}
}

// TestComponentRelease__rejectsAMalformedReleaseRequest covers KOSD-C-102's
// request shape: a namespaced target, a missing name and another action are all
// refused before any judgement.
func TestComponentRelease__rejectsAMalformedReleaseRequest(t *testing.T) {
	cases := map[string]func(map[string]any){
		"namespace": func(body map[string]any) { body["namespace"] = "default" },
		"name":      func(body map[string]any) { delete(body, "name") },
		"action":    func(body map[string]any) { body["action"] = "restart" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			stored := coverSystemComponent("comp-uid")
			judge := &coverReleaseJudge{verdict: ComponentReleaseVerdict{Accepted: true}}
			server := actionServer(t, seededDynamic(t, stored), func(config *Config) {
				config.ComponentRelease = judge
			}, stored)
			recorder := sendAction(t, server, coverReleaseBody(mutate))
			if recorder.Code != http.StatusBadRequest {
				t.Fatalf("release = %d %s, want 400", recorder.Code, recorder.Body)
			}
			if failure := routingFailure(t, recorder); failure.Code != CodeInvalidField {
				t.Fatalf("code = %q, want %q", failure.Code, CodeInvalidField)
			}
			if len(judge.names) != 0 {
				t.Fatalf("a malformed request reached the judge: %v", judge.names)
			}
		})
	}
}

// TestComponentRelease__refusesWhenTheJudgementCannotAnswer covers KOSD-C-102's
// failure answers: an unwired judge, a failing judge, an unreadable component,
// a stored component without immutable identity and a refused writer all leave
// no record behind.
func TestComponentRelease__refusesWhenTheJudgementCannotAnswer(t *testing.T) {
	t.Run("unwired judge", func(t *testing.T) {
		stored := coverSystemComponent("comp-uid")
		server := actionServer(t, seededDynamic(t, stored), nil, stored)
		recorder := sendAction(t, server, coverReleaseBody(nil))
		if recorder.Code != http.StatusInternalServerError {
			t.Fatalf("release = %d %s, want 500", recorder.Code, recorder.Body)
		}
	})
	t.Run("failing judge", func(t *testing.T) {
		stored := coverSystemComponent("comp-uid")
		server := actionServer(t, seededDynamic(t, stored), func(config *Config) {
			config.ComponentRelease = &coverReleaseJudge{err: errors.New("judge down")}
		}, stored)
		recorder := sendAction(t, server, coverReleaseBody(nil))
		if recorder.Code != http.StatusInternalServerError {
			t.Fatalf("release = %d %s, want 500", recorder.Code, recorder.Body)
		}
	})
	t.Run("unreadable component", func(t *testing.T) {
		source := &fakeSource{getErr: errors.New("api down")}
		server := actionServer(t, seededDynamic(t), func(config *Config) {
			config.Source = source
			config.ComponentRelease = &coverReleaseJudge{verdict: ComponentReleaseVerdict{Accepted: true}}
		})
		recorder := sendAction(t, server, coverReleaseBody(nil))
		if recorder.Code != http.StatusInternalServerError {
			t.Fatalf("release = %d %s, want 500", recorder.Code, recorder.Body)
		}
	})
	t.Run("component without uid", func(t *testing.T) {
		stored := coverSystemComponent("")
		server := actionServer(t, seededDynamic(t, stored), func(config *Config) {
			config.ComponentRelease = &coverReleaseJudge{verdict: ComponentReleaseVerdict{Accepted: true}}
		}, stored)
		recorder := sendAction(t, server, coverReleaseBody(nil))
		if recorder.Code != http.StatusInternalServerError {
			t.Fatalf("release = %d %s, want 500", recorder.Code, recorder.Body)
		}
	})
	t.Run("refused writer", func(t *testing.T) {
		stored := coverSystemComponent("comp-uid")
		client := seededDynamic(t, stored)
		client.(*dynamicfake.FakeDynamicClient).PrependReactor("create", "configmaps",
			func(ktesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("record store down")
			})
		server := actionServer(t, client, func(config *Config) {
			config.ComponentRelease = &coverReleaseJudge{verdict: ComponentReleaseVerdict{Accepted: true}}
		}, stored)
		recorder := sendAction(t, server, coverReleaseBody(nil))
		if recorder.Code != http.StatusBadGateway {
			t.Fatalf("release = %d %s, want 502", recorder.Code, recorder.Body)
		}
		records, err := client.Resource(configMapType.GVR()).Namespace(api.SystemNamespace).
			List(context.Background(), metav1.ListOptions{})
		if err != nil {
			t.Fatalf("list release records: %v", err)
		}
		if len(records.Items) != 0 {
			t.Fatalf("a refused writer left %d records", len(records.Items))
		}
	})
	t.Run("existing record unreadable", func(t *testing.T) {
		stored := coverSystemComponent("comp-uid")
		client := seededDynamic(t, stored)
		fakeClient := client.(*dynamicfake.FakeDynamicClient)
		fakeClient.PrependReactor("create", "configmaps",
			func(ktesting.Action) (bool, runtime.Object, error) {
				return true, nil, apierrors.NewAlreadyExists(schema.GroupResource{Resource: "configmaps"}, "release")
			})
		fakeClient.PrependReactor("get", "configmaps",
			func(ktesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("read down")
			})
		server := actionServer(t, client, func(config *Config) {
			config.ComponentRelease = &coverReleaseJudge{verdict: ComponentReleaseVerdict{Accepted: true}}
		}, stored)
		recorder := sendAction(t, server, coverReleaseBody(nil))
		if recorder.Code != http.StatusBadGateway {
			t.Fatalf("release = %d %s, want 502", recorder.Code, recorder.Body)
		}
	})
	t.Run("authorization refused", func(t *testing.T) {
		stored := coverSystemComponent("comp-uid")
		server := actionServer(t, seededDynamic(t, stored), func(config *Config) {
			config.Authorizer = actionDenier{}
			config.ComponentRelease = &coverReleaseJudge{verdict: ComponentReleaseVerdict{Accepted: true}}
		}, stored)
		recorder := sendAction(t, server, coverReleaseBody(nil))
		if recorder.Code != http.StatusForbidden {
			t.Fatalf("release = %d %s, want 403", recorder.Code, recorder.Body)
		}
	})
}
