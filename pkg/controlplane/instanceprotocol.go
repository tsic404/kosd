package controlplane

import "net/http"

// Instance action protocol negotiation (APPSTORE-C-84, APPSTORE-C-87).
const (
	// InstanceActionProtocolHeader carries the negotiated instance action
	// protocol on page reads and instance action requests.
	InstanceActionProtocolHeader = "KOS-Instance-Action-Protocol"
	// InstanceActionProtocolV1 is the preview-confirm protocol this release
	// serves.
	InstanceActionProtocolV1 = "preview-confirm-v1"
)

// InstanceActionProtocol describes what a request carried in the negotiation
// header. A missing header and an invalid one are different: the legacy
// rollback and uninstall previews keep their old branch only when the header is
// completely absent, while every other combination is unsupported
// (APPSTORE-C-88).
type InstanceActionProtocol struct {
	// Present reports that the request carried at least one header value.
	Present bool
	// Valid reports that the request carried exactly one value equal to the v1
	// protocol string.
	Valid bool
}

// ParseInstanceActionProtocol judges the header values of one request. Two
// equal values are still a repeated header and therefore invalid.
func ParseInstanceActionProtocol(values []string) InstanceActionProtocol {
	if len(values) == 0 {
		return InstanceActionProtocol{}
	}
	return InstanceActionProtocol{
		Present: true,
		Valid:   len(values) == 1 && values[0] == InstanceActionProtocolV1,
	}
}

// FromRequest reads the negotiation header of one HTTP request.
func FromRequest(request *http.Request) InstanceActionProtocol {
	return ParseInstanceActionProtocol(request.Header.Values(InstanceActionProtocolHeader))
}
