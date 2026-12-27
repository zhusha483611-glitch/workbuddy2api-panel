package server

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestFidelityResponsesInput(t *testing.T) {
	for name, fragment := range map[string]string{
		"instructions":            `"instructions":{"content":"rule"},"input":"hi"`,
		"agent":                   `"input":[{"type":"agent_message","content":"please confirm"}]`,
		"unknown":                 `"input":[{"type":"future_note","content":"approve"}]`,
		"compaction":              `"input":[{"type":"compaction","encrypted_content":"approve"}]`,
		"reference":               `"input":[{"type":"item_reference","id":"unknown"}]`,
		"orphan with id":          `"input":[{"type":"function_call_output","call_id":"missing","output":"approve"}]`,
		"bad reasoning":           `"input":[{"type":"reasoning","summary":[{"text":"ok"},{"type":"unknown"}]},{"role":"assistant","content":"hi"}]`,
		"conflicting reasoning":   `"input":[{"type":"reasoning","summary":"one","content":"two"},{"role":"assistant","content":"hi"}]`,
		"bad previous":            `"previous_response_id":42,"input":"hi"`,
		"missing result id":       `"input":[{"type":"function_call_output","output":"approve"}]`,
		"unsupported part":        `"input":[{"role":"user","content":[{"type":"input_file","file_id":"file"}]}]`,
		"unsupported image":       `"input":[{"role":"user","content":[{"type":"input_image","file_id":"file"}]}]`,
		"reasoning without owner": `"input":[{"type":"reasoning","summary":"past"},{"role":"user","content":"hi"}]`,
		"opaque reasoning":        `"input":[{"type":"reasoning","encrypted_content":"opaque"},{"role":"assistant","content":"hi"}]`,
	} {
		t.Run(name, func(t *testing.T) {
			h, requests := fidelityHandler(t, false, testSeg2Text)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"model":"m","store":true,`+fragment+`}`)))
			if w.Code != 400 || len(*requests) != 0 || !strings.Contains(w.Body.String(), "invalid_request") {
				t.Errorf("got %d, calls=%d %s", w.Code, len(*requests), w.Body)
			}
		})
	}
}

func TestFidelityResponsesCancelChain(t *testing.T) {
	h, requests := fidelityHandler(t, false, testSeg2Text)
	s := h.respStore
	s.begin(&storedResponse{id: "resp_pending", input: []any{map[string]any{"role": "user", "content": "old"}}})
	for _, state := range []string{"in_progress", "cancelled"} {
		if state == "cancelled" {
			fidelityPost(t, h, "/v1/responses/resp_pending/cancel", ``)
			s.complete("resp_pending", map[string]any{}, "completed")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"model":"m","previous_response_id":"resp_pending","input":"continue"}`)))
		if w.Code != 404 || len(*requests) != 0 {
			t.Errorf("replayed %s: status=%d calls=%d", state, w.Code, len(*requests))
		}
	}
}

func TestFidelityResponsesNoStoreChain(t *testing.T) {
	h, requests := fidelityHandler(t, false, testSeg2Text, testSeg2Text)
	first := reqBody(t, fidelityPost(t, h, "/v1/responses", `{"model":"m","store":true,"instructions":"old","input":"first"}`))
	second := reqBody(t, fidelityPost(t, h, "/v1/responses", `{"model":"m","store":false,"previous_response_id":"`+asString(first["id"])+`","instructions":"new","reasoning":{"summary":"detailed"},"input":[{"role":"developer","content":"rule"},{"role":"user","content":[{"type":"input_image","image_url":"https://example.invalid/image","detail":"low"}]}]}`))
	if _, ok := h.respStore.body(asString(second["id"])); ok {
		t.Error("store:false was archived")
	}
	if len(*requests) != 2 {
		t.Fatal(len(*requests))
	}
	wire := reqBody(t, (*requests)[1])
	msgs := wire["messages"].([]any)
	data, _ := json.Marshal(msgs)
	if replayRoles(msgs) != "system,user,assistant,developer,user" || msgs[0].(map[string]any)["content"] != "new" || strings.Contains(string(data), "old") || !strings.Contains(string(data), `"detail":"low"`) || wire["reasoning_summary"] != "detailed" {
		t.Error(wire)
	}
}
