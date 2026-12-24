package controlplane

import (
	"context"
	"net/http"
)

// handleDesktopEntryWriteResult reads the state of one admitted
// placeholder-free DesktopEntry write by its opaque result reference
// (KOSD-C-105). It authenticates the original session through the ordinary
// entry rules and never falls back to the target object or a list.
func (s *Server) handleDesktopEntryWriteResult(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	ctx, cancel := context.WithTimeout(r.Context(), s.timeout)
	defer cancel()

	grant, failure := s.judge(ctx, Request{Verb: VerbRead, Preauth: true})
	if failure != nil {
		writeError(w, failure)
		return
	}
	if grant.Actor == "" || grant.AccountID == "" || grant.SessionHash == "" {
		writeDesktopEntryResultFailure(w, CodeDesktopEntryWriteResultForbidden,
			"该结果引用不属于当前会话", http.StatusForbidden, false, true, SideEffectsNone)
		return
	}
	reader, ok := s.userWriteAdmission.(UserWriteResultLookup)
	if !ok {
		writeDesktopEntryResultFailure(w, CodeDesktopEntryWriteResultUnavailable,
			"写入结果暂不可读取", http.StatusServiceUnavailable, true, false, SideEffectsUnknown)
		return
	}
	record, found, err := reader.UserWriteResult(ctx, r.PathValue("resultId"))
	if err != nil {
		writeDesktopEntryResultFailure(w, CodeDesktopEntryWriteResultUnavailable,
			"写入结果暂不可读取", http.StatusServiceUnavailable, true, false, SideEffectsUnknown)
		return
	}
	if !found || record.ResultID == "" {
		writeDesktopEntryResultFailure(w, CodeDesktopEntryWriteResultForbidden,
			"该结果引用不存在或不属于当前会话", http.StatusForbidden, false, true, SideEffectsNone)
		return
	}
	install := s.installFor(record.Type)
	if record.AccountID != grant.AccountID || record.SessionHash != grant.SessionHash ||
		record.InstallationUID == "" || install.UID != record.InstallationUID {
		writeDesktopEntryResultFailure(w, CodeDesktopEntryWriteResultForbidden,
			"该结果引用不属于当前会话或原安装", http.StatusForbidden, false, true, SideEffectsNone)
		return
	}

	body := map[string]any{
		"resultPath": desktopEntryResultPath(record.ResultID),
		"state":      "accepted",
	}
	if record.FinishedAt != nil {
		if record.FailureCode == "" {
			body["state"] = "succeeded"
		} else {
			body["state"] = "failed"
			message := record.FailureMessage
			if message == "" {
				message = "桌面写入未能完成"
			}
			body["error"] = map[string]any{
				"code":                 record.FailureCode,
				"message":              message,
				"stage":                "execute",
				"objectRef":            nil,
				"sideEffects":          SideEffectsNone,
				"retryable":            false,
				"requires_user_action": true,
			}
		}
	}
	writeJSON(w, http.StatusOK, body)
}

func writeDesktopEntryResultFailure(w http.ResponseWriter, code, message string, status int, retryable, requiresUserAction bool, sideEffects SideEffects) {
	writeJSON(w, status, map[string]any{
		"error": map[string]any{
			"code":                 code,
			"message":              message,
			"stage":                "result",
			"objectRef":            nil,
			"sideEffects":          sideEffects,
			"retryable":            retryable,
			"requires_user_action": requiresUserAction,
		},
	})
}
