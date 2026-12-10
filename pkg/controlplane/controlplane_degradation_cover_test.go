package controlplane

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tsic404/kosd/pkg/degrade"
)

// coverProtection answers one fixed protection status (C-57).
type coverProtection struct{ status degrade.ProtectionStatus }

// Status implements Protection.
func (p coverProtection) Status() degrade.ProtectionStatus { return p.status }

// coverDefinitions answers one fixed definition-version result (C-16).
type coverDefinitions struct {
	missing []string
	err     error
}

// MissingDefinitions implements Definitions.
func (d coverDefinitions) MissingDefinitions(context.Context, string, string, []string) ([]string, error) {
	return d.missing, d.err
}

// readHealth calls the health probe and decodes its answer.
func readHealth(t *testing.T, server *Server) (int, healthResponse) {
	t.Helper()
	recorder := routingCall(t, server, http.MethodGet, "/api/v1/system/health", nil)
	response := healthResponse{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode the health answer %q: %v", recorder.Body, err)
	}
	return recorder.Code, response
}

// TestHealth__neverReportsOkFromAnUnmeasuredProcess covers C-56 and C-57: an
// unwired or unmeasurable protection is unavailable, a degraded one keeps its
// reason, and only a fresh measurement reports ok.
func TestHealth__neverReportsOkFromAnUnmeasuredProcess(t *testing.T) {
	t.Run("unwired protection", func(t *testing.T) {
		server := routingServer(t, func(config *Config) {
			config.Degradation = routingDegradation{state: degrade.State{IsReadOnly: true}}
		})
		status, response := readHealth(t, server)
		if status != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503", status)
		}
		if response.Status != "unavailable" || response.Reason != ReasonProtectionUnwired {
			t.Fatalf("answer = %+v, want the unwired reason", response)
		}
		if !response.State.IsReadOnly {
			t.Fatalf("state = %+v, want the degraded source's state", response.State)
		}
		if response.Protection.IsMeasurable || response.Protection.UnmeasurableReason != ReasonProtectionUnwired {
			t.Fatalf("protection = %+v, want an unmeasurable verdict", response.Protection)
		}
	})
	t.Run("unmeasurable with a reason", func(t *testing.T) {
		server := routingServer(t, func(config *Config) {
			config.Protection = coverProtection{status: degrade.ProtectionStatus{
				IsMeasurable:       false,
				UnmeasurableReason: "sample window empty",
			}}
		})
		status, response := readHealth(t, server)
		if status != http.StatusServiceUnavailable || response.Reason != "sample window empty" {
			t.Fatalf("answer = %d %+v, want the protection's own reason", status, response)
		}
	})
	t.Run("unmeasurable without a reason", func(t *testing.T) {
		server := routingServer(t, func(config *Config) {
			config.Protection = coverProtection{status: degrade.ProtectionStatus{IsMeasurable: false}}
		})
		status, response := readHealth(t, server)
		if status != http.StatusServiceUnavailable || response.Reason != degrade.ReasonNoReading {
			t.Fatalf("answer = %d %+v, want the fixed no-reading reason", status, response)
		}
	})
	t.Run("degraded", func(t *testing.T) {
		server := routingServer(t, func(config *Config) {
			config.Protection = coverProtection{status: degrade.ProtectionStatus{
				IsMeasurable: true,
				IsDegraded:   true,
				Reason:       "real-time listening suspended",
			}}
		})
		status, response := readHealth(t, server)
		if status != http.StatusOK || response.Status != "degraded" || response.Protection.Reason != "real-time listening suspended" {
			t.Fatalf("answer = %d %+v, want a degraded verdict", status, response)
		}
	})
	t.Run("healthy", func(t *testing.T) {
		server := routingServer(t, func(config *Config) {
			config.Protection = coverProtection{status: degrade.ProtectionStatus{IsMeasurable: true}}
		})
		status, response := readHealth(t, server)
		if status != http.StatusOK || response.Status != "ok" {
			t.Fatalf("answer = %d %+v, want ok", status, response)
		}
	})
}

// TestRefuseFullStorage__refusesOnlyWhenTheDiskCannotTakeTheNewVolume covers
// C-56: only a volume write consults the disk, an unreadable capacity refuses,
// and a full disk is its own stable failure.
func TestRefuseFullStorage__refusesOnlyWhenTheDiskCannotTakeTheNewVolume(t *testing.T) {
	volume := desiredObject{
		Ref:  kernelRef("Volume", "default", "data"),
		Type: kernelTypeOf(t, "Volume"),
	}
	application := desiredObject{
		Ref:  kernelRef("Application", "default", "shop"),
		Type: kernelTypeOf(t, "Application"),
	}
	cases := []struct {
		name       string
		capacity   StorageCapacity
		object     desiredObject
		wantRefuse bool
		wantCode   string
		wantStatus int
	}{
		{name: "no capacity source", object: volume},
		{name: "another kind", capacity: planStorage{full: true, reason: "disk full"}, object: application},
		{name: "capacity unreadable", capacity: planStorage{err: errors.New("disk down")}, object: volume,
			wantRefuse: true, wantCode: CodeInternal, wantStatus: http.StatusInternalServerError},
		{name: "disk not full", capacity: planStorage{}, object: volume},
		{name: "disk full", capacity: planStorage{full: true, reason: "no free inodes"}, object: volume,
			wantRefuse: true, wantCode: CodeStorageFull, wantStatus: http.StatusServiceUnavailable},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			server := routingServer(t, func(config *Config) {
				config.StorageCapacity = testCase.capacity
			})
			recorder := httptest.NewRecorder()
			refused := server.refuseFullStorage(recorder, context.Background(), testCase.object)
			if refused != testCase.wantRefuse {
				t.Fatalf("refused = %v, want %v", refused, testCase.wantRefuse)
			}
			if !testCase.wantRefuse {
				if recorder.Code != http.StatusOK {
					t.Fatalf("an accepted write wrote %d", recorder.Code)
				}
				if recorder.Body.Len() != 0 {
					t.Fatalf("an accepted write wrote %q", recorder.Body)
				}
				return
			}
			if recorder.Code != testCase.wantStatus {
				t.Fatalf("status = %d, want %d", recorder.Code, testCase.wantStatus)
			}
			failure := routingFailure(t, recorder)
			if failure.Code != testCase.wantCode {
				t.Fatalf("code = %q, want %q", failure.Code, testCase.wantCode)
			}
			if failure.Object == nil || failure.Object.Name != testCase.object.Ref.Name {
				t.Fatalf("failure object = %+v, want the volume", failure.Object)
			}
		})
	}
}

// TestRefuseFullStorageSet__judgesOnlyASetThatCreatesAVolume covers C-56: an
// apply that writes no volume never reads the disk, while one that does carries
// the same stable failure the single write answers.
func TestRefuseFullStorageSet__judgesOnlyASetThatCreatesAVolume(t *testing.T) {
	volume := desiredObject{Ref: kernelRef("Volume", "default", "data"), Type: kernelTypeOf(t, "Volume")}
	application := desiredObject{Ref: kernelRef("Application", "default", "shop"), Type: kernelTypeOf(t, "Application")}

	server := routingServer(t, nil)
	if failure := server.refuseFullStorageSet(context.Background(), []desiredObject{volume}); failure != nil {
		t.Fatalf("a set without a capacity source = %v, want nil", failure)
	}

	server = routingServer(t, func(config *Config) {
		config.StorageCapacity = planStorage{full: true, reason: "disk full"}
	})
	if failure := server.refuseFullStorageSet(context.Background(), []desiredObject{application}); failure != nil {
		t.Fatalf("a set without a volume = %v, want nil", failure)
	}
	if failure := server.refuseFullStorageSet(context.Background(), []desiredObject{application, volume}); failure == nil || failure.Code != CodeStorageFull {
		t.Fatalf("a full-disk set = %v, want the stable storage failure", failure)
	}

	server = routingServer(t, func(config *Config) {
		config.StorageCapacity = planStorage{err: errors.New("disk down")}
	})
	if failure := server.refuseFullStorageSet(context.Background(), []desiredObject{volume}); failure == nil || failure.Code != CodeInternal {
		t.Fatalf("an unreadable capacity = %v, want the internal failure", failure)
	}

	server = routingServer(t, func(config *Config) {
		config.StorageCapacity = planStorage{}
	})
	if failure := server.refuseFullStorageSet(context.Background(), []desiredObject{volume}); failure != nil {
		t.Fatalf("a set on a free disk = %v, want nil", failure)
	}
}

// TestRequireServedDefinitions__refusesToBuildWithoutAUsableObjectModel covers
// C-16: a definition set missing the required version, and one that cannot be
// read, both stop the build; an empty or unwired one does not.
func TestRequireServedDefinitions__refusesToBuildWithoutAUsableObjectModel(t *testing.T) {
	if err := requireServedDefinitions(nil); err != nil {
		t.Fatalf("unwired definitions = %v, want nil", err)
	}
	if err := requireServedDefinitions(coverDefinitions{}); err != nil {
		t.Fatalf("complete definitions = %v, want nil", err)
	}
	missing := requireServedDefinitions(coverDefinitions{missing: []string{"Volume"}})
	if missing == nil || !strings.Contains(missing.Error(), "Volume") {
		t.Fatalf("missing definitions = %v, want the missing kind named", missing)
	}
	unreadable := requireServedDefinitions(coverDefinitions{err: errors.New("api down")})
	if unreadable == nil || !strings.Contains(unreadable.Error(), "api down") {
		t.Fatalf("unreadable definitions = %v, want the read error named", unreadable)
	}
}
