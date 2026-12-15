package pages

import (
	"bytes"
	"context"
	"encoding/json"
	"net/url"
	"strings"

	"github.com/tsic404/kosd/pkg/identity"
)

// appTokenReadOnlyReason is the fixed reason a page read with a window
// application token attaches to every row it projects (KOSD-C-85).
const appTokenReadOnlyReason = "窗口应用令牌仅可读取；写入请使用控制台页面"

// appTokenRead reports whether the read runs under a window application token
// rather than a console session (KOSD-C-85, KOSD-C-86).
func appTokenRead(ctx context.Context) bool {
	_, ok := identity.AppFromContext(ctx)
	return ok
}

// appTokenValue projects one page value for an application token: links that
// point to a write or outside the token's read surface are omitted, while the
// rest of the value stays as the reader produced it (KOSD-C-85). The value is
// normalized through the JSON boundary because readers return typed values whose
// `links` fields are not otherwise inspectable here. Only application-token
// reads pay this copy; a console session keeps the typed value unchanged.
func appTokenValue(value any) any {
	if value == nil {
		return nil
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return value
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var decoded any
	if err := decoder.Decode(&decoded); err != nil {
		return value
	}
	return omitUnreadableLinks(decoded)
}

// omitUnreadableLinks walks a JSON value and drops every `links` entry whose
// target is not a declared application-token read (KOSD-C-85).
func omitUnreadableLinks(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		cleaned := make(map[string]any, len(typed))
		for key, entry := range typed {
			if key == "links" {
				if kept, ok := readableLinks(entry); ok {
					cleaned[key] = kept
				}
				continue
			}
			cleaned[key] = omitUnreadableLinks(entry)
		}
		return cleaned
	case []any:
		cleaned := make([]any, len(typed))
		for index, entry := range typed {
			cleaned[index] = omitUnreadableLinks(entry)
		}
		return cleaned
	default:
		return value
	}
}

// readableLinks keeps the links of one `links` value that point at a declared
// read path and omits the rest. An empty result drops the `links` key itself.
func readableLinks(value any) (any, bool) {
	switch typed := value.(type) {
	case string:
		return readableLink(typed)
	case map[string]any:
		kept := make(map[string]any, len(typed))
		for key, entry := range typed {
			if link, ok := readableLink(entry); ok {
				kept[key] = link
			}
		}
		if len(kept) == 0 {
			return nil, false
		}
		return kept, true
	case []any:
		kept := make([]any, 0, len(typed))
		for _, entry := range typed {
			if link, ok := readableLink(entry); ok {
				kept = append(kept, link)
			}
		}
		if len(kept) == 0 {
			return nil, false
		}
		return kept, true
	default:
		return nil, false
	}
}

// readableLink accepts one link value when it is a relative control-plane path
// on the application token's declared read surface.
func readableLink(value any) (string, bool) {
	link, ok := value.(string)
	if !ok || !readableLinkPath(link) {
		return "", false
	}
	return link, true
}

// readableLinkPath reports whether link addresses a GET/HEAD read an
// application token may call (KOSD-C-85). Absolute URLs, other hosts and paths
// outside the declared read surface are not reachable by the token.
func readableLinkPath(link string) bool {
	parsed, err := url.Parse(link)
	if err != nil || parsed.IsAbs() || parsed.Host != "" || parsed.User != nil {
		return false
	}
	if !strings.HasPrefix(parsed.Path, "/") {
		return false
	}
	return identity.AppReadPath(parsed.Path)
}
