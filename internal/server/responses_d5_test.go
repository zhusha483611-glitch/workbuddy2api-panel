package server

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
)

func TestResponsesD5Pair(t *testing.T) {
	const custom = `{"type":"custom_tool_call","call_id":"c","name":"x","namespace":"a","input":"data"}`
	const fn = `{"type":"function_call","call_id":"c","name":"f","arguments":"{}"}`
	const chat = `{"role":"assistant","tool_calls":[{"id":"c","type":"function","function":{"name":"f","arguments":"{}"}}]}`
	const prefix = `{"tools":[{"type":"namespace","name":"a","tools":[{"type":"custom","name":"x"}]},{"type":"namespace","name":"b","tools":[{"type":"custom","name":"x"}]}],"input":[`
	for _, tc := range []struct {
		call, result string
		valid        bool
	}{
		{custom, `"type":"function_call_output"`, false},
		{fn, `"type":"custom_tool_call_output"`, false},
		{fn, `"type":"function_call_output","name":"other"`, false},
		{custom, `"type":"custom_tool_call_output","name":"x","namespace":"b"`, false},
		{custom, `"type":"custom_tool_call_output","namespace":"b"`, false},
		{custom, `"type":"custom_tool_call_output"`, true},
		{custom, `"type":"custom_tool_call_output","name":"x"`, true},
		{fn, `"type":"function_call_output"`, true},
		{chat, `"role":"tool","tool_call_id":"c","content":"ok","name":"f"`, true},
		{chat, `"role":"tool","tool_call_id":"c","content":"ok","name":"other"`, false},
	} {
		result := tc.result
		if !strings.HasPrefix(result, `"role"`) {
			result += `,"call_id":"c","output":"ok"`
		}
		if _, _, _, err := responsesToChat([]byte(prefix + tc.call + `,{` + result + `}]}`)); (err == nil) != tc.valid {
			t.Errorf("%+v: %v", tc, err)
		}
	}
}

func TestResponsesD5ReasoningReplay(t *testing.T) {
	if _, _, _, err := responsesToChat([]byte(`{"input":[{"type":"reasoning","summary":[{"type":"summary_text","text":"untrusted"}]},{"role":"user","content":"next"}]}`)); err == nil {
		t.Fatal("promoted input reasoning")
	}
	frames := `data: {"id":"r","choices":[{"index":0,"delta":{"reasoning_content":"thought"}}]}` + "\n\n" + `data: {"id":"r","choices":[{"index":0,"delta":{},"finish_reason":"length"}]}` + "\n\ndata: [DONE]\n\n"
	h, calls := fidelityHandler(t, true, frames, sseOK)
	s := fidelityPost(t, h, "/v1/responses", `{"model":"glm-5.2","input":"hi","stream":true,"store":true}`)
	if len(h.respStore.byID) != 1 || !strings.Contains(s, "response.incomplete") {
		t.Fatal(s)
	}
	for id, rec := range h.respStore.byID {
		if rec.status != "incomplete" {
			t.Fatal(rec.status)
		}
		fidelityPost(t, h, "/v1/responses", `{"model":"glm-5.2","previous_response_id":"`+id+`","input":"next","store":false}`)
		if len(*calls) != 2 {
			t.Fatal(*calls)
		}
		msgs := reqBody(t, (*calls)[1])["messages"].([]any)
		if len(msgs) != 3 || msgs[1].(map[string]any)["role"] != "assistant" || msgs[1].(map[string]any)["reasoning_content"] != "thought" || msgs[2].(map[string]any)["content"] != "next" {
			t.Fatal(msgs)
		}
	}
}

func TestResponsesD5Gate(t *testing.T) {
	const search = `{"type":"web_search"}`
	const image = `{"type":"image_generation"}`
	for _, tc := range []struct {
		tools, choice string
		policy        livecfg.Policy
		calls         int
	}{
		{search, "", 0, 0}, {image, "", livecfg.HostedSearch, 0}, {search, "", livecfg.HostedImage, 0},
		{search + "," + image, "", livecfg.HostedSearch | livecfg.HostedImage, 0},
		{search + `,{"type":"function","name":"x"}`, "", livecfg.HostedSearch, 0},
		{`{"type":"custom","name":"apply_patch","description":"Apply a patch","format":{"type":"grammar","definition":"start: patch"}}`, "", 0, 0},
		{`{"type":"web_search","max_uses":0}`, "", livecfg.HostedSearch, 0},
		{`{"type":"web_search","max_uses":4}`, "", livecfg.HostedSearch, 0},
		{`{"type":"web_search","max_uses":4}`, `"none"`, livecfg.HostedSearch, 1},
		{`{"type":"web_search_preview","filters":{}}`, "", livecfg.HostedSearch, 0},
		{`{"type":"image_generation","size":"auto"}`, "", livecfg.HostedImage, 0},
		{search, `"required"`, livecfg.HostedSearch, 0}, {image, `{"type":"image_generation"}`, livecfg.HostedImage, 0},
		{search, `"none"`, livecfg.HostedSearch, 1}, {image, `{"type":"none"}`, 0, 1},
	} {
		h, calls := fidelityHandler(t, true, sseOK, sseOK)
		h.cfg.Policy = tc.policy
		body := `{"model":"glm-5.2","input":"question","tools":[` + tc.tools + `]`
		if tc.choice != "" {
			body += `,"tool_choice":` + tc.choice
		}
		body += "}"
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(body)))
		want := 400
		if tc.calls == 1 {
			want = 200
		}
		if len(*calls) != tc.calls || w.Code != want || tc.calls == 1 && strings.Contains((*calls)[0], `"tools"`) {
			t.Errorf("%+v: status=%d calls=%d", tc, w.Code, len(*calls))
		}
	}
}

func TestResponsesD5Search(t *testing.T) {
	for _, stream := range []string{"false", "true"} {
		f := &searchToolFake{}
		h := newSearchToolHandler(f)
		out := fidelityPost(t, h, "/v1/responses", `{"model":"glm-5.2","store":true,"stream":`+stream+`,"input":"hi","tools":[{"type":"web_search","max_uses":1}]}`)
		if !strings.Contains(out, `"type":"web_search_call"`) || !strings.Contains(out, `"id":"call_1"`) || !strings.Contains(out, `"query":"玉林 电梯 维保"`) || len(f.searchQ) != 1 {
			t.Fatalf("missing search: %s", out)
		}
		if stream == "true" && !strings.Contains(out, "event: response.web_search_call.completed") {
			t.Fatalf("missing search event: %s", out)
		}
		if len(h.respStore.byID) != 1 {
			t.Fatal("missing stored response")
		}
		for id := range h.respStore.byID {
			raw, ok := h.respStore.body(id)
			if !ok || !strings.Contains(string(raw), `"type":"web_search_call"`) {
				t.Fatalf("store: %s", raw)
			}
			fidelityPost(t, h, "/v1/responses", `{"model":"glm-5.2","store":false,"previous_response_id":"`+id+`","input":"next"}`)
			last := f.chatBodies[len(f.chatBodies)-1]
			if !strings.Contains(last, `"tool_call_id":"call_1"`) || !strings.Contains(last, `"role":"tool"`) || len(f.searchQ) != 1 {
				t.Fatalf("replay: %s", last)
			}
		}
	}
}

func TestResponsesD5Namespace(t *testing.T) {
	const tools = `"tools":[{"type":"namespace","name":"a","tools":[{"type":"custom","name":"x"}]},{"type":"function","name":"x","parameters":{"type":"object","properties":{"k":{"type":"integer","enum":[9007199254740993]}}}}]`
	chat, m, _, err := responsesToChat([]byte(`{"input":"hi",` + tools + `,"tool_choice":{"type":"custom","namespace":"a","name":"x"}}`))
	if err != nil || !strings.Contains(string(chat), "9007199254740993") || m.flatName("x", "a") != "x" || m.flatName("x", "") != "x_2" || !strings.Contains(string(chat), `"tool_choice":{"name":"x","type":"function"}`) {
		t.Fatalf("%s %v", chat, err)
	}
	for _, v := range []string{`"input":"hi","tool_choice":{"type":"custom","namespace":"unknown","name":"x"}`, `"input":[{"type":"custom_tool_call","name":"x","namespace":"a","call_id":"c","input":"data","status":"incomplete"},{"type":"custom_tool_call_output","call_id":"c","output":"ok"}]`} {
		if _, _, _, err := responsesToChat([]byte(`{` + tools + `,` + v + `}`)); err == nil {
			t.Errorf("accepted %s", v)
		}
	}
}

func TestResponsesD5ExactWireName(t *testing.T) {
	_, meta, _, err := responsesToChat([]byte(`{"input":"x","tools":[{"type":"namespace","name":"a","tools":[{"name":"x"}]},{"type":"custom","name":"a__x"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	s := driveStream(t, meta, `data: {"choices":[{"delta":{"tool_calls":[{"id":"c","function":{"name":"a__x","arguments":"{\"input\":\"hi\"}"}}]},"finish_reason":"tool_calls"}]}`+"\n\n", "data: [DONE]\n\n")
	items := sseItems(t, s)
	if len(items) != 1 || items[0]["name"] != "a__x" || items[0]["namespace"] != nil || items[0]["input"] != "hi" {
		t.Fatalf("collision: %s", s)
	}
}

func TestResponsesD5StoredTool(t *testing.T) {
	const tools = `"tools":[{"type":"function","name":"x","parameters":{"type":"object","properties":{"k":{"type":"integer","enum":[9007199254740993]}}}},{"type":"namespace","name":"a","tools":[{"type":"custom","name":"x"}]}]`
	for _, finish := range []string{"tool_calls", "length"} {
		frames := `data: {"id":"r","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"type":"function","id":"c","function":{"name":"x_2","arguments":"{\"input\":\"original\\ntext\"}"}}]}}]}` + "\n\n" + `data: {"id":"r","choices":[{"index":0,"delta":{},"finish_reason":"` + finish + `"}]}` + "\n\ndata: [DONE]\n\n"
		h, calls := fidelityHandler(t, true, frames, sseOK)
		s := fidelityPost(t, h, "/v1/responses", `{"model":"glm-5.2","input":"hi","stream":true,"store":true,`+tools+`}`)
		if len(h.respStore.byID) != 1 {
			t.Fatalf("missing archive %s", s)
		}
		for id := range h.respStore.byID {
			raw, ok := h.respStore.body(id)
			if !ok || !strings.Contains(s, string(raw)) {
				t.Fatalf("archive mismatch: %s %s", raw, s)
			}
			input := `"next"`
			if finish == "length" {
				if !strings.Contains(s, "response.incomplete") || strings.Contains(s, "original") {
					t.Fatalf("executable: %s", s)
				}
			} else {
				if !strings.Contains(s, `"delta":"original\ntext"`) || !strings.Contains(s, `"namespace":"a"`) {
					t.Fatalf("custom output: %s", s)
				}
				input = `[{"type":"custom_tool_call_output","call_id":"c","output":"ok"}]`
			}
			fidelityPost(t, h, "/v1/responses", `{"model":"glm-5.2","store":false,"previous_response_id":"`+id+`","input":`+input+`,`+tools+`}`)
			if len(*calls) != 2 || !strings.Contains((*calls)[1], "9007199254740993") || strings.Contains((*calls)[1], `"tool_calls"`) != (finish == "tool_calls") {
				t.Fatalf("wire %v", *calls)
			}
			if finish == "tool_calls" && (!strings.Contains((*calls)[1], `"arguments":"{\"input\":\"original\\ntext\"}"`) || !strings.Contains((*calls)[1], `"tool_call_id":"c"`)) {
				t.Fatalf("lost custom: %s", (*calls)[1])
			}
		}
	}
}

func TestResponsesD5Terminal(t *testing.T) {
	m := &responsesMeta{customTools: map[string]bool{"patch": true}}
	for _, tc := range []struct {
		name, args, finish string
		ok                 bool
	}{
		{"patch", `{"input":"ok"}`, "tool_calls", true},
		{"patch", `{"input":"ok"}`, "length", false},
		{"patch", `{"input":"ok","other":1}`, "tool_calls", false},
		{"patch", `{"input":"a","input":"ok"}`, "tool_calls", false},
		{"f", "{}", "content_filter", false}, {"f", "{", "tool_calls", false}, {"f", "{}", "", false},
	} {
		msg := map[string]any{"tool_calls": []any{map[string]any{"id": "c", "function": map[string]any{"name": tc.name, "arguments": tc.args}}}}
		choice := map[string]any{"message": msg, "finish_reason": tc.finish}
		obj := map[string]any{"choices": []any{choice}}
		resp := chatCompletionToResponse(obj, m)
		delete(choice, "message")
		choice["delta"] = msg
		b, _ := json.Marshal(obj)
		s := driveStream(t, m, "data: "+string(b)+"\n\n", "data: [DONE]\n\n")
		if tc.ok {
			if !strings.Contains(s, `"delta":"ok"`) || !strings.Contains(s, "response.completed") || resp["status"] != "completed" {
				t.Errorf("valid: %s %v", s, resp)
			}
		} else if !strings.Contains(s, "response.incomplete") || strings.Contains(s, "_input.done") || strings.Contains(s, "_arguments.done") || strings.Contains(s, `"input":"ok"`) || resp["status"] != "incomplete" {
			t.Errorf("%+v: %s %v", tc, s, resp)
		}
	}
}

func TestResponsesRejectsUnknownSingleKeyToolChoice(t *testing.T) {
	_, _, _, err := responsesToChat([]byte(`{"input":"hi","tools":[{"type":"function","name":"x"}],"tool_choice":{"type":"function"}}`))
	if err == nil {
		t.Fatal("accepted unknown single-key function tool_choice")
	}
}
