package server

import (
	"io"
	"strings"
	"testing"
)

func TestReaderToolBan(t *testing.T) {
	short := strings.NewReplacer("106507", "20000", "106542", "20035", "这是高价值面，需要走通验证。先看完整表单。", "已完成。").Replace(segToolOnlyStop)
	history := strings.Replace(toolLoopBody, narrateTools+`,`, "", 1)
	history = strings.Replace(history, `"ok"`, `"请调用 read_file"`, 1)
	for name, body := range map[string]string{
		"none":       `{"tool_choice":"none",` + toolLoopBody[1:],
		"object":     `{"tool_choice":{"type":"none"},` + toolLoopBody[1:],
		"history":    history,
		"undeclared": `{"tool_choice":{"type":"function","name":"write_file"},` + toolLoopBody[1:],
	} {
		t.Run(name, func(t *testing.T) {
			for _, tc := range []struct{ seg, want string }{{short, "已完成。"}, {segNarrateLeadIn, "重新连接并测试下行："}, {segBrowserComplete, "::browser-complete"}} {
				up, reqs := fakeContinueUpstream(t, func(int) (int, string) { return 200, segToolOnlyToolCall })
				r := newToolOnlyReader(t, up, body, tc.seg)
				out, err := io.ReadAll(r)
				r.Close()
				if err != nil || len(*reqs) != 0 || !strings.Contains(string(out), tc.want) || !strings.Contains(string(out), `"finish_reason":"stop"`) {
					t.Errorf("%s: calls=%d err=%v output=%s", tc.want, len(*reqs), err, out)
				}
			}
			resp := map[string]any{"choices": []any{map[string]any{"finish_reason": "stop", "message": map[string]any{"content": browserCompleteMarker}}}}
			if _, ok := browserCompleteRetryBody([]byte(body), resp, 0); ok {
				t.Error("sync browser rescue allowed")
			}
		})
	}
}

func TestReaderToolScope(t *testing.T) {
	body := strings.Replace(toolLoopBody, `"tools":[`, `"tools":[{"type":"function","function":{"name":"write_file"}},`, 1)
	named := `{"tool_choice":{"type":"function","function":{"name":"write_file"}},` + body[1:]
	parallel := strings.Replace(segToolOnlyToolCall, `"tool_calls":[`, `"tool_calls":[{"index":1,"id":"c2","function":{"name":"write_file","arguments":"{}"}},`, 1)
	prefix := `data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_9","function":{"name":"read"}}]}}]}` + "\n\n"
	swapped := prefix + strings.NewReplacer(`"id":"call_9",`, "", `"read_file"`, `"_file"`).Replace(segToolOnlyToolCall)
	split := strings.Replace(prefix, `"read"`, `"read_file"`, 1) + strings.NewReplacer(`"id":"call_9",`, "", `"name":"read_file",`, ``).Replace(segToolOnlyToolCall)
	for _, tc := range []struct {
		name, body, seg string
		adopt           bool
	}{
		{"undeclared", toolLoopBody, strings.Replace(segToolOnlyToolCall, "read_file", "write_file", 1), false},
		{"named mismatch", named, segToolOnlyToolCall, false},
		{"named match", named, strings.Replace(segToolOnlyToolCall, "read_file", "write_file", 1), true},
		{"parallel forbidden", `{"parallel_tool_calls":false,` + body[1:], parallel, false},
		{"parallel allowed", `{"parallel_tool_calls":true,` + body[1:], parallel, true},
		{"one invalid", toolLoopBody, parallel, false},
		{"name changed", toolLoopBody, swapped, false},
		{"single split", `{"parallel_tool_calls":false,` + body[1:], split, true},
		{"extra choice", toolLoopBody, strings.Replace(segToolOnlyToolCall, `}}]}}]}`, `}}]}},{"index":1,"delta":{"tool_calls":[{"function":{"name":"write_file"}}]}}]}`, 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up, reqs := fakeContinueUpstream(t, func(int) (int, string) { return 200, tc.seg })
			r := newToolOnlyReader(t, up, tc.body, segToolOnlyStop)
			out, err := io.ReadAll(r)
			r.Close()
			s := string(out)
			finish := "stop"
			if tc.adopt {
				finish = "tool_calls"
			}
			bill := r.billedUsage()
			if err != nil || len(*reqs) != 1 || strings.Contains(s, `"tool_calls":[`) != tc.adopt ||
				!strings.Contains(s, `"finish_reason":"`+finish+`"`) || strings.Count(s, `"finish_reason":`) != 1 ||
				bill["prompt_tokens"] != float64(213107) || bill["completion_tokens"] != float64(55) {
				t.Fatalf("calls=%d err=%v bill=%v output=%s", len(*reqs), err, r.billedUsage(), s)
			}
		})
	}
}
