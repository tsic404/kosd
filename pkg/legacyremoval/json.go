package legacyremoval

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"regexp"
	"strings"
	"unicode/utf8"
)

var requestIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// validRequestID reports whether one client supplied request ID matches the
// frozen grammar (KOSD-C-133).
func validRequestID(value string) bool {
	return requestIDPattern.MatchString(value)
}

// decodePublicBody reads a strict UTF-8 JSON object, rejecting duplicate
// keys, nulls where strings are required and undeclared keys (KOSD-C-133,
// KOSD-C-135).
func decodePublicBody(r *http.Request, allowed ...string) (map[string]any, *apiFailure) {
	object, failure := decodeJSONObject(r)
	if failure != nil {
		return nil, failure
	}
	permitted := map[string]bool{}
	for _, key := range allowed {
		permitted[key] = true
	}
	for key := range object {
		if !permitted[key] {
			return nil, invalidRequest("请求包含未声明的字段")
		}
	}
	return object, nil
}

// decodeJSONObject reads a strict UTF-8 JSON object body.
func decodeJSONObject(r *http.Request) (map[string]any, *apiFailure) {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || !strings.EqualFold(mediaType, "application/json") {
		return nil, invalidRequest("请求的 Content-Type 必须是 application/json")
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, MaxRequestBytes+1))
	if err != nil {
		return nil, invalidRequest("无法读取请求正文")
	}
	if len(data) > MaxRequestBytes {
		return nil, invalidRequest("请求正文超过上限")
	}
	value, err := parseStrictJSON(data)
	if err != nil {
		return nil, invalidRequest("请求正文不是合法的 JSON 对象")
	}
	object, ok := value.(map[string]any)
	if !ok {
		return nil, invalidRequest("请求正文必须是 JSON 对象")
	}
	return object, nil
}

// parseStrictJSON parses one JSON value, rejecting duplicate object keys and
// invalid UTF-8.
func parseStrictJSON(data []byte) (any, error) {
	if !utf8.Valid(data) {
		return nil, errors.New("invalid utf-8")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	value, err := parseJSONValue(decoder)
	if err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("trailing json content")
	}
	return value, nil
}

func parseJSONValue(decoder *json.Decoder) (any, error) {
	token, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	switch value := token.(type) {
	case json.Delim:
		switch value {
		case '{':
			object := map[string]any{}
			for decoder.More() {
				keyToken, err := decoder.Token()
				if err != nil {
					return nil, err
				}
				key, ok := keyToken.(string)
				if !ok {
					return nil, errors.New("object key is not a string")
				}
				if _, exists := object[key]; exists {
					return nil, errors.New("duplicate object key")
				}
				member, err := parseJSONValue(decoder)
				if err != nil {
					return nil, err
				}
				object[key] = member
			}
			end, err := decoder.Token()
			if err != nil || end != json.Delim('}') {
				return nil, errors.New("unterminated object")
			}
			return object, nil
		case '[':
			array := make([]any, 0)
			for decoder.More() {
				member, err := parseJSONValue(decoder)
				if err != nil {
					return nil, err
				}
				array = append(array, member)
			}
			end, err := decoder.Token()
			if err != nil || end != json.Delim(']') {
				return nil, errors.New("unterminated array")
			}
			return array, nil
		default:
			return nil, errors.New("unexpected delimiter")
		}
	default:
		return token, nil
	}
}

// requiredString reads one required non-empty string member.
func requiredString(object map[string]any, key string) (string, bool) {
	raw, present := object[key]
	if !present {
		return "", false
	}
	value, ok := raw.(string)
	if !ok || value == "" {
		return "", false
	}
	return value, true
}

// nullableString reads one required member that may be a non-empty string or
// JSON null.
func nullableString(object map[string]any, key string) (*string, bool) {
	raw, present := object[key]
	if !present {
		return nil, false
	}
	if raw == nil {
		return nil, true
	}
	value, ok := raw.(string)
	if !ok {
		return nil, false
	}
	copied := value
	return &copied, true
}

// requireNullableString reads a required member whose value may be null or a
// string; an empty string is not accepted for a required identity.
func requireNullableString(object map[string]any, key string) (*string, bool) {
	value, ok := nullableString(object, key)
	if !ok {
		return nil, false
	}
	if value != nil && *value == "" {
		return nil, false
	}
	return value, true
}
