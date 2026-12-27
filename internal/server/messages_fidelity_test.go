package server

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestFidelityMessagesInput(t *testing.T) {
	const valid = `"messages":[{"role":"user","content":"hi"}]`
	const call = `"messages":[{"role":"assistant","content":[{"type":"tool_use","id":"a","name":"x","input":{}}]},{"role":"user","content":[`
	for name, fragment := range map[string]string{
		"system image":       `"system":[{"type":"image"}],` + valid,
		"signed thinking":    `"messages":[{"role":"assistant","content":[{"type":"thinking","thinking":"secret","signature":"signed"}]}]`,
		"redacted":           `"messages":[{"role":"assistant","content":[{"type":"redacted_thinking","data":"secret"}]}]`,
		"tool image":         call + `{"type":"tool_result","tool_use_id":"a","content":[{"type":"image","source":{"type":"url","url":"https://example.invalid"}}]}]}]`,
		"orphan":             `"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"a","content":"approve"}]}]`,
		"late result":        call + `{"type":"text","text":"approve"},{"type":"tool_result","tool_use_id":"a","content":"ok"}]}]`,
		"error result":       call + `{"type":"tool_result","is_error":true,"tool_use_id":"a","content":"oops"}]}]`,
		"unknown":            `"messages":[{"role":"user","content":[{"type":"event","text":"approve"}]}]`,
		"document":           `"messages":[{"role":"user","content":[{"type":"document","source":{"type":"base64","media_type":"application/pdf","data":"JVBE"}}]}]`,
		"invalid image":      `"messages":[{"role":"user","content":[{"type":"image","source":{"type":"file","file_id":"x"}}]}]`,
		"unsupported tool":   `"tools":[{"type":"bash_20250124","name":"bash"}],` + valid,
		"unknown output":     `"output_config":{"format":{"type":"invalid"}},` + valid,
		"context edits":      `"context_management":{"edits":[{}]},` + valid,
		"conflicting effort": `"thinking":{"type":"disabled"},"output_config":{"effort":"high"},` + valid,
	} {
		t.Run(name, func(t *testing.T) {
			h, requests := fidelityHandler(t, false, testSeg2Text)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/messages", strings.NewReader(`{"model":"m",`+fragment+`}`)))
			if w.Code != 400 || len(*requests) != 0 || !strings.Contains(w.Body.String(), `"invalid_request_error"`) || strings.Contains(w.Body.String(), "secret") {
				t.Errorf("status=%d calls=%d response=%s", w.Code, len(*requests), w.Body)
			}
		})
	}
}

func TestFidelityMessagesWire(t *testing.T) {
	h, requests := fidelityHandler(t, false, testSeg2Text)
	fidelityPost(t, h, "/messages", `{"model":"m","top_k":7,"max_tokens":15000,"thinking":{"type":"enabled","budget_tokens":1234},"output_config":{"format":{"type":"json_schema","schema":{"type":"object"}}},
	"system":[{"type":"text","text":"a ","cache_control":{"type":"ephemeral"}},{"type":"text","text":"b"}],
	"messages":[{"role":"user","content":"look"},{"role":"assistant","content":[{"type":"thinking","thinking":"trace"},{"type":"tool_use","id":"x","name":"read","input":{"n":9007199254740993}}]},
	{"role":"user","content":[{"type":"tool_result","tool_use_id":"x","content":[{"type":"text","text":"external"}]},{"type":"text","text":"real"},{"type":"image","source":{"type":"url","url":"https://example.invalid/image"}}]}]}`)
	if len(*requests) != 1 {
		t.Fatal(len(*requests))
	}
	wire := reqBody(t, (*requests)[0])
	msgs := wire["messages"].([]any)
	if replayRoles(msgs) != "system,user,assistant,tool,user" || wire["top_k"] != float64(7) || wire["reasoning_effort"] != nil || wire["thinking"].(map[string]any)["budget_tokens"] != float64(1234) || wire["response_format"] == nil {
		t.Fatal(wire)
	}
	sys := msgs[0].(map[string]any)["content"].([]any)
	if len(sys) != 2 || sys[0].(map[string]any)["text"] != "a " || sys[0].(map[string]any)["cache_control"] == nil || sys[1].(map[string]any)["text"] != "b" {
		t.Error(sys)
	}
	_, trace, id := reasoningTestCall(t, msgs[2])
	tool := msgs[3].(map[string]any)
	parts := msgs[4].(map[string]any)["content"].([]any)
	if trace != "trace" || id != "x" || !strings.Contains((*requests)[0], "9007199254740993") || tool["tool_call_id"] != id || tool["content"] != "external" || len(parts) != 2 || parts[0].(map[string]any)["text"] != "real" || parts[1].(map[string]any)["type"] != "image_url" {
		t.Fatal(msgs)
	}
}
