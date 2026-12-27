package server

import (
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
	"github.com/misakano7545/workbuddy2api-panel/internal/upstream"
)

func TestNativeReturnScope(t *testing.T) {
	const a = `,"tools":[{"type":"function","function":{"name":"A"}}]`
	const both = `,"tools":[{"type":"function","function":{"name":"A"}},{"type":"function","function":{"name":"B"}}]`
	const start = `data: {"choices":[{"delta":{"content":"visible","reasoning_content":"thinking","tool_calls":[{"index":0,"id":"call_a","type":"function","function":{"arguments":"{"}}]}}]}` + "\n\n"
	const end = `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"A","arguments":"}"}}]}}]}` + "\n\n"
	const second = `data: {"choices":[{"delta":{"tool_calls":[{"index":1,"id":"call_b","type":"function","function":{"name":"B","arguments":"{}"}}]}}]}` + "\n\n"
	const finish = `data: {"choices":[{"delta":{},"finish_reason":"tool_calls"}]}` + "\n\n"
	const usage = `data: {"choices":[],"usage":{"prompt_tokens":7,"completion_tokens":6,"total_tokens":13}}` + "\n\ndata: [DONE]\n\n"
	for _, path := range []string{"stream", "pseudo", "sync"} {
		for _, tc := range []struct {
			name, fields, tail string
			count              int
		}{
			{"none", a + `,"tool_choice":"none"`, end + finish, 0},
			{"object", `,"tool_choice":{"type":"none"}`, end + finish, 0},
			{"named", both + `,"tool_choice":{"type":"function","function":{"name":"B"}}`, end + finish, 0},
			{"serial", both + `,"parallel_tool_calls":false`, end + second + finish, 0},
			{"undeclared", a, strings.Replace(end, `"A"`, `"B"`, 1) + finish, 0},
			{"mixed", a, end + second + finish, 0},
			{"conflict", both, end + strings.Replace(second, `"index":1`, `"index":0`, 1) + finish, 0},
			{"short_name", both + `,"tool_choice":"B"`, end + finish, 0},
			{"bad_arguments", both, end + strings.Replace(second, `"{}"`, `"{"`, 1) + finish, 0},
			{"escaped_key", `,"\u0074ools":[{"type":"function","name":"B"}]`, end + finish, 0},
			{"hosted", "", end + finish, 0},
			{"late_error", a, end + finish + `data: {"error":{"message":"late"}}` + "\n\n", 0},
			{"late_name", a + `,"parallel_tool_calls":false`, end + finish, 1},
			{"unrestricted", "", end + finish, 1},
			{"parallel", both, end + second + finish, 2},
		} {
			t.Run(path+"/"+tc.name, func(t *testing.T) {
				segments := []string{start + tc.tail + usage}
				if tc.name == "hosted" {
					segments = append([]string{webSearchCallStream()}, segments...)
				}
				h, reqs := fidelityHandler(t, false, segments...)
				h.cfg.PseudoStream = path == "pseudo"
				body := fmt.Sprintf(`{"model":"deepseek-v4.1-flash","stream":%t,"messages":[{"role":"user","content":"hi"}]%s}`, path != "sync", tc.fields)
				var out string
				if tc.name == "hosted" {
					w := httptest.NewRecorder()
					ctx := context.WithValue(context.Background(), behaviorKey{}, &upstream.ChatBehavior{Policy: livecfg.HostedSearch})
					r := httptest.NewRequestWithContext(ctx, "POST", "/v1/chat/completions", strings.NewReader(body))
					h.serveChat(w, r, func(ctx context.Context, b []byte, realm string) (hostedResult, error) {
						obj := reqBody(t, string(b))
						msgs := obj["messages"].([]any)
						calls, probe, _, err := h.hostedProbe(ctx, obj, msgs, realm, webSearchToolName)
						if err != nil || len(calls) != 1 {
							t.Fatalf("probe: %v %v", calls, err)
						}
						body, err := h.hostedBody(obj, append(msgs, probe.message, toolResultMsg(calls[0].ID, "result")))
						return hostedResult{body: body}, err
					})
					out = w.Body.String()
				} else {
					out = fidelityPost(t, h, "/v1/chat/completions", body)
				}
				st, _ := h.cfg.Pool.Status("test")
				if len(*reqs) != len(segments) || st.InFlight != 0 || strings.Count(out, `"total_tokens":13`) != 1 || !strings.Contains(out, "visible") || !strings.Contains(out, "thinking") {
					t.Fatalf("requests=%d in flight=%d %s", len(*reqs), st.InFlight, out)
				}
				if tc.count == 0 {
					if strings.Contains(out, `"tool_calls"`) || strings.Contains(out, "call_a") || strings.Contains(out, `"arguments"`) || (!strings.Contains(out, `"finish_reason":"length"`) && !strings.Contains(out, `"error"`)) {
						t.Fatal(out)
					}
				} else if strings.Count(out, `"arguments":"{}"`) != tc.count || strings.Count(out, `"name":"A"`) != 1 || strings.Count(out, `"name":"B"`) != tc.count-1 || strings.Count(out, `"finish_reason":"tool_calls"`) != 1 {
					t.Fatal(out)
				}
			})
		}
	}
}
