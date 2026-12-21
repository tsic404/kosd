package legacyremoval

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
)

// maxInventoryBody bounds one controller response (KOSD-C-128).
const maxInventoryBody = 8 << 20

// HTTPInventoryClient calls the independent controller over its private
// mutual-TLS HTTPS 8443 service (KOSD-C-128).
type HTTPInventoryClient struct {
	// BaseURL is the controller's private HTTPS origin, normally
	// https://<controller-host>:8443.
	BaseURL string
	// HTTP is the mutual-TLS client; nil uses http.DefaultClient.
	HTTP *http.Client
}

// Query sends one internal inventory query and validates the response.
func (c *HTTPInventoryClient) Query(ctx context.Context, query InventoryQuery) (InventoryResponse, error) {
	if c == nil || c.BaseURL == "" {
		return InventoryResponse{}, errors.New("legacyremoval: inventory controller endpoint is not configured")
	}
	body, err := json.Marshal(query)
	if err != nil {
		return InventoryResponse{}, fmt.Errorf("legacyremoval: encode inventory query: %w", err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.BaseURL, "/")+InventoryPath, bytes.NewReader(body))
	if err != nil {
		return InventoryResponse{}, fmt.Errorf("legacyremoval: build inventory query: %w", err)
	}
	request.Header.Set("Content-Type", "application/json")
	client := c.HTTP
	if client == nil {
		client = http.DefaultClient
	}
	response, err := client.Do(request)
	if err != nil {
		return InventoryResponse{}, fmt.Errorf("legacyremoval: inventory query failed: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return InventoryResponse{}, fmt.Errorf("legacyremoval: inventory query status %d", response.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, maxInventoryBody+1))
	if err != nil {
		return InventoryResponse{}, fmt.Errorf("legacyremoval: read inventory response: %w", err)
	}
	if len(data) > maxInventoryBody {
		return InventoryResponse{}, errors.New("legacyremoval: inventory response is too large")
	}
	return DecodeInventoryResponse(data, query)
}

// DecodeInventoryResponse strictly validates one internal inventory response
// against the request it answers (KOSD-C-128). Unknown fields are ignored for
// forward compatibility.
func DecodeInventoryResponse(data []byte, query InventoryQuery) (InventoryResponse, error) {
	value, err := parseStrictJSON(data)
	if err != nil {
		return InventoryResponse{}, fmt.Errorf("legacyremoval: invalid inventory JSON: %w", err)
	}
	object, ok := value.(map[string]any)
	if !ok {
		return InventoryResponse{}, errors.New("legacyremoval: inventory response must be an object")
	}
	var response InventoryResponse
	var valid bool
	if response.RequestID, valid = requiredString(object, "requestId"); !valid {
		return InventoryResponse{}, errors.New("legacyremoval: inventory response missing requestId")
	}
	if response.InstallationUID, valid = requiredString(object, "installationUID"); !valid {
		return InventoryResponse{}, errors.New("legacyremoval: inventory response missing installationUID")
	}
	if response.Namespace, valid = requiredString(object, "namespace"); !valid {
		return InventoryResponse{}, errors.New("legacyremoval: inventory response missing namespace")
	}
	if response.FenceEpoch, valid = requiredString(object, "fenceEpoch"); !valid {
		return InventoryResponse{}, errors.New("legacyremoval: inventory response missing fenceEpoch")
	}
	if response.GateState, valid = requiredString(object, "gateState"); !valid {
		return InventoryResponse{}, errors.New("legacyremoval: inventory response missing gateState")
	}
	if response.InventoryRevision, valid = requiredString(object, "inventoryRevision"); !valid {
		return InventoryResponse{}, errors.New("legacyremoval: inventory response missing inventoryRevision")
	}
	if response.SnapshotResourceVersion, valid = requireNullableString(object, "snapshotResourceVersion"); !valid {
		return InventoryResponse{}, errors.New("legacyremoval: inventory response has invalid snapshotResourceVersion")
	}
	if response.ReasonCode, valid = nullableString(object, "reasonCode"); !valid {
		return InventoryResponse{}, errors.New("legacyremoval: inventory response has invalid reasonCode")
	}
	if response.ReasonCode != nil && *response.ReasonCode == "" {
		return InventoryResponse{}, errors.New("legacyremoval: inventory response has empty reasonCode")
	}
	rawObjects, present := object["objects"]
	if !present {
		return InventoryResponse{}, errors.New("legacyremoval: inventory response missing objects")
	}
	objectList, ok := rawObjects.([]any)
	if !ok {
		return InventoryResponse{}, errors.New("legacyremoval: inventory response objects must be an array")
	}
	// Echo and state-specific invariants.
	if response.RequestID != query.RequestID || response.InstallationUID != query.InstallationUID ||
		response.Namespace != query.Namespace || response.FenceEpoch != query.WriteFence.Epoch {
		return InventoryResponse{}, errors.New("legacyremoval: inventory response does not echo the request")
	}
	switch response.GateState {
	case GatePassed:
		if response.SnapshotResourceVersion == nil || *response.SnapshotResourceVersion == "" || response.ReasonCode != nil {
			return InventoryResponse{}, errors.New("legacyremoval: passed response needs snapshotResourceVersion and null reasonCode")
		}
	case GatePending:
		if response.ReasonCode == nil || *response.ReasonCode != "inventory_pending" {
			return InventoryResponse{}, errors.New("legacyremoval: pending response needs inventory_pending reasonCode")
		}
		if response.SnapshotResourceVersion != nil {
			return InventoryResponse{}, errors.New("legacyremoval: pending response must have null snapshotResourceVersion")
		}
	case GateSourceUnavailable:
		if response.ReasonCode == nil || *response.ReasonCode != "source_unavailable" {
			return InventoryResponse{}, errors.New("legacyremoval: source_unavailable response needs source_unavailable reasonCode")
		}
		if response.SnapshotResourceVersion != nil {
			return InventoryResponse{}, errors.New("legacyremoval: source_unavailable response must have null snapshotResourceVersion")
		}
	default:
		return InventoryResponse{}, errors.New("legacyremoval: unknown gateState")
	}
	if response.GateState != GatePassed && len(objectList) != 0 {
		return InventoryResponse{}, errors.New("legacyremoval: non-passed response must have empty objects")
	}
	seen := map[string]bool{}
	response.Objects = make([]InventoryObject, 0, len(objectList))
	for _, raw := range objectList {
		item, ok := raw.(map[string]any)
		if !ok {
			return InventoryResponse{}, errors.New("legacyremoval: inventory object must be an object")
		}
		var entry InventoryObject
		if entry.UID, valid = requiredString(item, "uid"); !valid {
			return InventoryResponse{}, errors.New("legacyremoval: inventory object missing uid")
		}
		if entry.ResourceVersion, valid = requiredString(item, "resourceVersion"); !valid {
			return InventoryResponse{}, errors.New("legacyremoval: inventory object missing resourceVersion")
		}
		if entry.Name, valid = requiredString(item, "name"); !valid {
			return InventoryResponse{}, errors.New("legacyremoval: inventory object missing name")
		}
		if entry.Owner, valid = nullableString(item, "owner"); !valid {
			return InventoryResponse{}, errors.New("legacyremoval: inventory object has invalid owner")
		}
		if entry.CleanupState, valid = nullableString(item, "cleanupState"); !valid {
			return InventoryResponse{}, errors.New("legacyremoval: inventory object has invalid cleanupState")
		}
		if entry.CleanupState != nil {
			switch *entry.CleanupState {
			case "legacy_owner_unavailable", CleanupStateLegacyUnverifiable:
			default:
				return InventoryResponse{}, errors.New("legacyremoval: inventory object has unknown cleanupState")
			}
		}
		rawRef, present := item["applicationRef"]
		if !present {
			return InventoryResponse{}, errors.New("legacyremoval: inventory object missing applicationRef")
		}
		if rawRef != nil {
			refObject, ok := rawRef.(map[string]any)
			if !ok {
				return InventoryResponse{}, errors.New("legacyremoval: applicationRef must be an object or null")
			}
			var ref InventoryRef
			var valid bool
			if ref.Group, valid = nullableString(refObject, "group"); !valid {
				return InventoryResponse{}, errors.New("legacyremoval: applicationRef has invalid group")
			}
			if ref.Kind, valid = nullableString(refObject, "kind"); !valid {
				return InventoryResponse{}, errors.New("legacyremoval: applicationRef has invalid kind")
			}
			if ref.Namespace, valid = nullableString(refObject, "namespace"); !valid {
				return InventoryResponse{}, errors.New("legacyremoval: applicationRef has invalid namespace")
			}
			if ref.Name, valid = nullableString(refObject, "name"); !valid {
				return InventoryResponse{}, errors.New("legacyremoval: applicationRef has invalid name")
			}
			if ref.UID, valid = nullableString(refObject, "uid"); !valid {
				return InventoryResponse{}, errors.New("legacyremoval: applicationRef has invalid uid")
			}
			if ref.ResourceVersion, valid = nullableString(refObject, "resourceVersion"); !valid {
				return InventoryResponse{}, errors.New("legacyremoval: applicationRef has invalid resourceVersion")
			}
			entry.ApplicationRef = &ref
		}
		if seen[entry.UID] {
			return InventoryResponse{}, errors.New("legacyremoval: inventory response repeats a UID")
		}
		seen[entry.UID] = true
		response.Objects = append(response.Objects, entry)
	}
	if !sort.SliceIsSorted(response.Objects, func(i, j int) bool {
		return response.Objects[i].UID < response.Objects[j].UID
	}) {
		return InventoryResponse{}, errors.New("legacyremoval: inventory objects are not sorted by UID")
	}
	return response, nil
}
