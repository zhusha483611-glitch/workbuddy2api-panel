package server

import (
	"encoding/json"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/auth"
	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
	"github.com/misakano7545/workbuddy2api-panel/internal/upstream"
)

func fidelityHandler(t *testing.T, off bool, segments ...string) (*Handler, *[]string) {
	t.Helper()
	up, requests := fakeContinueUpstream(t, func(i int) (int, string) {
		if i > len(segments) {
			return 400, `{"error":"unexpected generation"}`
		}
		return 200, segments[i-1]
	})
	up.SanitizeFingerprints.Store(true)
	up.SetEffortPolicy(&upstream.EffortPolicy{Enabled: true, ClientPriority: true, DefaultEffort: "high", OverrideScope: "level"})
	pool := testPoolWith(&auth.Auth{UID: "test", AccessToken: "mock", ExpiresAt: 9999999999})
	live := livecfg.New(livecfg.Snapshot{NarrationOff: off, ToolOnlyOff: off})
	return NewHandler(Config{Pool: pool, Upstream: up, PromptMode: "passthrough", Live: live}), requests
}

func fidelityPost(t *testing.T, h *Handler, endpoint, body string) string {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", endpoint, strings.NewReader(body)))
	if w.Code != 200 || strings.Contains(w.Body.String(), internalNudgePrefix) {
		t.Fatalf("response %d: %s", w.Code, w.Body)
	}
	return w.Body.String()
}

func TestFidelityChat(t *testing.T) {
	for _, mode := range []string{"native", "enhanced"} {
		t.Run(mode, func(t *testing.T) { checkFidelityChat(t, mode == "enhanced") })
	}
}

func checkFidelityChat(t *testing.T, enhanced bool) {
	const label = "你在一次 API 调用中扮演 assistant。工具传输协议：只输出 JSON。"
	const user = "只看刚才的工具结果，确认后仅回复“已完成。”，不要再调用任何工具。"
	const start = `{"model":"deepseek-v4.1-flash","stream":true,`
	const msgs = `"messages":[{"role":"system","content":"系统规范"},{"role":"user","content":"hi"}]}`
	const basic = start + msgs
	const native = start + `"tool_choice":"auto","parallel_tool_calls":false,` + narrateTools + `,` + msgs
	tool := start + narrateTools + `,` + strings.Replace(narrateReqMessages, `"messages":[`, `"messages":[{"role":"system","content":"系统规范"},`, 1) + `}`
	syncTool := strings.Replace(tool, `"stream":true`, `"stream":false`, 1)
	final := strings.Replace(tool, "查 user-store 的批量赋值", user, 1)
	const short = "这是高价值面，需要走通验证。先看完整表单。"
	finished := strings.Replace(segToolOnlyStop, short, "已完成。", 1)
	for _, tc := range []struct {
		name, body, first, second, nudge, end string
		off                                   bool
	}{
		{"native_tools", native, testSeg2Text, "", "", "stop", false},
		{"wrapper_as_text", strings.Replace(basic, "hi", label, 1), segNarrateLeadIn, "", "", "stop", false},
		{"no_tools", basic, segNarrateLeadIn, "", "", "stop", false},
		{"lead_in", tool, segNarrateLeadIn, segNarrateContinue, narrationNudge, "stop", false},
		{"lead_in_off", tool, segNarrateLeadIn, "", "", "stop", true},
		{"completed", final, finished, segToolOnlyToolCall, toolOnlyNudge, "tool_calls", false},
		{"completed_off", final, finished, "", "", "stop", true},
		{"short_19999", final, strings.NewReplacer("106507", "19999", "106542", "20034").Replace(finished), "", "", "stop", false},
		{"short_20000", final, strings.NewReplacer("106507", "20000", "106542", "20035").Replace(finished), segToolOnlyToolCall, toolOnlyNudge, "tool_calls", false},
		{"none", strings.Replace(final, `"tools":`, `"tool_choice":"none","tools":`, 1), finished, segToolOnlyText, "", "stop", false},
		{"none_object", strings.Replace(final, `"tools":`, `"tool_choice":{"type":"none"},"tools":`, 1), segNarrateLeadIn, segNarrateContinue, "", "stop", false},
		{"await_user", tool, strings.Replace(segToolOnlyStop, short, "请确认后我再处理。", 1), "", "", "stop", false},
		{"length_off", basic, testSeg1Text, testSeg2Text, continueNudge, "stop", true},
		{"browser_off", tool, segBrowserComplete, segBrowserCompleteContinue, browserCompleteNudge, "stop", true},
		{"browser_sync_off", syncTool, segBrowserComplete, segBrowserCompleteContinue, browserCompleteNudge, "stop", true},
		{"lead_in_sync", syncTool, segNarrateLeadIn, "", "", "stop", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, requests := fidelityHandler(t, tc.off, tc.first, tc.second)
			if enhanced {
				h.cfg.Policy = continuationTestPolicy
			} else {
				tc.nudge, tc.end = "", "stop"
				if tc.name == "length_off" {
					tc.end = "length"
				}
			}
			s := fidelityPost(t, h, "/v1/chat/completions", tc.body)
			if tc.nudge == "" {
				want, err := upstream.Aggregate(strings.NewReader(tc.first))
				if err != nil {
					t.Fatal(err)
				}
				var got map[string]any
				if strings.Contains(tc.body, `"stream":true`) {
					got, err = upstream.Aggregate(strings.NewReader(s))
					if err != nil {
						t.Fatal(err)
					}
				} else {
					got = reqBody(t, s)
				}
				message := func(obj map[string]any) any { return obj["choices"].([]any)[0].(map[string]any)["message"] }
				if !reflect.DeepEqual(message(got), message(want)) {
					t.Errorf("changed response: %v want %v", got, message(want))
				}
			}
			if !strings.Contains(s, `"finish_reason":"`+tc.end+`"`) || strings.Count(s, `"finish_reason":"`) != 1 {
				t.Errorf("unexpected terminal: %s", s)
			}
			calls := 1
			if tc.nudge != "" {
				calls++
			}
			if len(*requests) != calls {
				t.Fatalf("got %d calls, want %d", len(*requests), calls)
			}
			first := reqBody(t, (*requests)[0])
			want := reqBody(t, tc.body)["messages"].([]any)
			got := first["messages"].([]any)
			if len(got) != len(want) {
				t.Fatalf("messages: %v", got)
			}
			for i, v := range want {
				for _, k := range []string{"role", "content", "tool_call_id", "tool_calls"} {
					if !reflect.DeepEqual(got[i].(map[string]any)[k], v.(map[string]any)[k]) {
						t.Errorf("message %d %s: %v", i, k, got[i])
					}
				}
			}
			if tc.name == "native_tools" && (first["tool_choice"] != "auto" || first["parallel_tool_calls"] != false || len(first["tools"].([]any)) != 1) {
				t.Errorf("tool contract: %v", first)
			}
			if strings.HasPrefix(tc.name, "none") && (first["tools"] != nil || first["tool_choice"] != nil) {
				t.Errorf("expected tools removed: %v", first)
			}
			if calls == 2 {
				next := reqBody(t, (*requests)[1])
				msgs := next["messages"].([]any)
				if !reflect.DeepEqual(got, msgs[:len(got)]) || first["prompt_cache_key"] != next["prompt_cache_key"] || next["extra_vars"].(map[string]any)["initiator"] != "agent" {
					t.Errorf("continuation changed prefix, cache or initiator: %v", next)
				}
				last := msgs[len(msgs)-1].(map[string]any)
				if last["role"] != "user" || last["content"] != internalNudgePrefix+tc.nudge || last["startsNewUserRequest"] != false || last["conversationRequestId"] != nil {
					t.Errorf("unexpected synthetic user: %v", last)
				}
			}
		})
	}
}

func TestFidelityResponsesReplay(t *testing.T) {
	for _, mode := range []string{"native", "enhanced"} {
		t.Run(mode, func(t *testing.T) { checkFidelityReplay(t, mode == "enhanced") })
	}
}

func checkFidelityReplay(t *testing.T, enhanced bool) {
	segments := []string{segNarrateLeadIn, testSeg2Text}
	if enhanced {
		segments = []string{segNarrateLeadIn, segNarrateContinue, testSeg2Text}
	}
	h, requests := fidelityHandler(t, false, segments...)
	if enhanced {
		h.cfg.Policy = continuationTestPolicy
	}
	const start = `{"model":"deepseek-v4.1-flash","instructions":"系统规范","store":true,"stream":true,`
	s := fidelityPost(t, h, "/v1/responses", start+`"tools":[{"type":"function","name":"read_file","parameters":{"type":"object"}}],"input":[{"role":"user","content":"看看"},{"type":"function_call","call_id":"c1","name":"read_file","arguments":"{}"},{"type":"function_call_output","call_id":"c1","output":"ok"}]}`)
	var id string
	for line := range strings.SplitSeq(s, "\n") {
		if data, ok := strings.CutPrefix(line, "data: "); ok {
			var ev struct {
				Type     string
				Response struct{ ID string }
			}
			if json.Unmarshal([]byte(data), &ev) == nil && ev.Type == "response.completed" {
				id = ev.Response.ID
			}
		}
	}
	if id == "" || len(*requests) != len(segments)-1 {
		t.Fatalf("first round: calls=%d %s", len(*requests), s)
	}
	fidelityPost(t, h, "/v1/responses", start+`"previous_response_id":"`+id+`","input":"下一轮"}`)
	if len(*requests) != len(segments) {
		t.Fatalf("got %d calls", len(*requests))
	}
	for i, raw := range *requests {
		msgs := reqBody(t, raw)["messages"].([]any)
		if !enhanced {
			roles := []string{"system", "user", "assistant", "tool"}
			if i == 1 {
				roles = append(roles, "assistant", "user")
			}
			if len(msgs) != len(roles) {
				t.Fatalf("hop %d: %v", i+1, msgs)
			}
			for j, role := range roles {
				if msgs[j].(map[string]any)["role"] != role {
					t.Errorf("hop %d: %v", i+1, msgs)
				}
			}
			if i == 1 && (msgs[4].(map[string]any)["content"] != "5G 已降到 10 dBm。重新连接并测试下行：" || msgs[4].(map[string]any)["tool_calls"] != nil || msgs[5].(map[string]any)["content"] != "下一轮") {
				t.Errorf("replay: %v", msgs)
			}
		}
		b, _ := json.Marshal(msgs)
		nudge := strings.Contains(string(b), internalNudgePrefix)
		joined := strings.Contains(string(b), "重新连接并测试下行：下行 400-600 Mbps 稳定。")
		if nudge != (enhanced && i == 1) || joined != (enhanced && i == 2) {
			t.Errorf("hop %d: %s", i+1, b)
		}
	}
}
