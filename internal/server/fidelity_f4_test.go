package server

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
	"github.com/misakano7545/workbuddy2api-panel/internal/usage"
)

const f4Responses = "/v1/responses"

// Equivalent requests in the three client formats, before any gateway conversion.
func f4Request(path, mode string) string {
	start := fmt.Sprintf(`{"model":"glm-5.2","temperature":0,"stream":%t,`, mode != "sync")
	switch path {
	case g5Chat:
		return start + `"max_tokens":32,"prompt_cache_key":"client-key","messages":[{"role":"system","content":"rule"},{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"lookup","parameters":{"type":"object"}}}]}`
	case f4Responses:
		return start + `"max_output_tokens":32,"prompt_cache_key":"client-key","instructions":"rule","input":"hi","tools":[{"type":"function","name":"lookup","parameters":{"type":"object"}}]}`
	default:
		return start + `"max_tokens":32,"system":"rule","messages":[{"role":"user","content":"hi"}],"tools":[` + msgClient + `]}`
	}
}

func f4CheckInput(t *testing.T, path, body, sent string) {
	t.Helper()
	in, out := reqBody(t, body), reqBody(t, sent)
	msgs := out["messages"].([]any)
	budget := in["max_tokens"]
	if path == f4Responses {
		budget = in["max_output_tokens"]
	}
	if replayRoles(msgs) != "system,user" || msgs[0].(map[string]any)["content"] != "rule" || msgs[1].(map[string]any)["content"] != "hi" ||
		out["model"] != in["model"] || out["max_tokens"] != budget || out["temperature"] != in["temperature"] || out["thinking"] != nil || out["stream"] != true {
		t.Fatalf("input=%s outbound=%v", body, out)
	}
	tools := out["tools"].([]any)
	if len(tools) != 1 || tools[0].(map[string]any)["function"].(map[string]any)["name"] != "lookup" || (in["prompt_cache_key"] != nil && out["prompt_cache_key"] != in["prompt_cache_key"]) {
		t.Fatal(out)
	}
}

func TestF4Matrix(t *testing.T) {
	const calls = `{"tool_calls":[{"index":0,"id":"call_a","type":"function","function":{"name":"lookup","arguments":"{}"}},{"index":1,"id":"call_b","type":"function","function":{"name":"lookup","arguments":"{}"}}]}`
	for _, path := range []string{g5Chat, f4Responses, "/v1/messages"} {
		for _, mode := range []string{"sync", "stream", "pseudo"} {
			for _, tc := range []struct {
				name, finish, chat, responses, messages, reason string
				prompt                                          int64
			}{
				{"short1k", "stop", "stop", "completed", "end_turn", "", 1000},
				{"short50k", "stop", "stop", "completed", "end_turn", "", 50000},
				{"short100k", "stop", "stop", "completed", "end_turn", "", 100000},
				{"length", "length", "length", "incomplete", "max_tokens", "max_output_tokens", 1000},
				{"filter", "content_filter", "content_filter", "incomplete", "refusal", "content_filter", 1000},
				{"parallel", "tool_calls", "tool_calls", "completed", "tool_use", "", 1000},
				{"broken_tool", "tool_calls", "length", "incomplete", "max_tokens", "", 1000},
				{"eof", "", "length", "incomplete", "max_tokens", "", 1000},
			} {
				t.Run(mode+path+"/"+tc.name, func(t *testing.T) {
					body := f4Request(path, mode)
					total := tc.prompt + 5
					delta := `{"content":"done:"}`
					if tc.finish == "tool_calls" {
						delta = calls
						if tc.name == "broken_tool" {
							delta = strings.Replace(delta, `"arguments":"{}"`, `"arguments":"{"`, 1)
						}
					}
					frames := `data: {"choices":[{"index":0,"delta":` + delta + `}]}` + "\n\n"
					if tc.finish != "" {
						frames += `data: {"choices":[{"index":0,"delta":{},"finish_reason":"` + tc.finish + `"}]}` + "\n\n"
					}
					frames += fmt.Sprintf(`data: {"choices":[],"usage":{"prompt_tokens":%d,"completion_tokens":5,"total_tokens":%d,"credit":0.25}}`, tc.prompt, total) + "\n\n"
					if tc.finish != "" {
						frames += "data: [DONE]\n\n"
					}
					h, sent := fidelityHandler(t, false, frames)
					h.cfg.PseudoStream, h.cfg.Usage = mode == "pseudo", usage.New("")
					e := e6Record(t, h)
					w := httptest.NewRecorder()
					h.ServeHTTP(w, httptest.NewRequest("POST", path, strings.NewReader(body)))
					wire := w.Body.String()
					if len(*sent) != 1 {
						t.Fatalf("calls=%d", len(*sent))
					}
					f4CheckInput(t, path, body, (*sent)[0])
					g5Ledger(t, h, e, "test", 1, total, .25)
					f := e.Fidelity
					if f.OriginalFinish != tc.finish || f.MissingUsage != 0 || f.BilledTokens == nil || *f.BilledTokens != total || len(f.Changes) != 0 {
						t.Fatalf("upstream=%s summary=%+v", tc.finish, f)
					}
					if tc.name == "broken_tool" && (strings.Contains(wire, "call_a") || strings.Contains(wire, "call_b") || strings.Contains(wire, `"name":"lookup"`)) {
						t.Fatalf("partial call escaped: %s", wire)
					}
					// A committed stream reports an error event. Aggregation can return an incomplete answer instead.
					if mode == "stream" && tc.name == "broken_tool" || mode != "sync" && tc.name == "eof" {
						want, marker := "error", `"error":`
						if path == f4Responses {
							want, marker = "failed", "event: response.failed\n"
						} else if path == "/v1/messages" {
							marker = "event: error\n"
						}
						if path == g5Chat && mode == "stream" {
							requireOneTerminal(t, wire)
							if f.VisibleTokens == nil || *f.VisibleTokens != total {
								t.Fatalf("missing delivered usage: %s", wire)
							}
						} else if f.VisibleTokens != nil {
							t.Fatalf("error without client usage: %s", wire)
						}
						if e.OK || f.ReturnedFinish != want || strings.Count(wire, marker) != 1 || strings.Contains(wire, "event: response.completed") || strings.Contains(wire, "event: message_stop") {
							t.Fatalf("unexpected error delivery: %+v %s", f, wire)
						}
						return
					}
					want, key, tool := tc.chat, "finish_reason", `"name":"lookup"`
					switch path {
					case g5Chat:
						if mode != "sync" {
							requireOneTerminal(t, wire)
						}
					case f4Responses:
						want, key, tool = tc.responses, "status", `"type":"function_call"`
						if tc.reason != "" && !strings.Contains(wire, `"reason":"`+tc.reason+`"`) {
							t.Fatal(wire)
						}
						if mode != "sync" {
							if strings.Count(wire, "event: response."+want+"\n") != 1 {
								t.Fatal(wire)
							}
							// Inspect the delivered response, not repeated item deltas.
							_, wire, _ = strings.Cut(wire, "event: response."+want+"\n")
						}
					case "/v1/messages":
						want, key, tool = tc.messages, "stop_reason", `"type":"tool_use"`
						if mode != "sync" && strings.Count(wire, "event: message_stop\n") != 1 {
							t.Fatal(wire)
						}
					}
					if w.Code != 200 || f.ReturnedFinish != want || !strings.Contains(wire, `"`+key+`":"`+want+`"`) || f.VisibleTokens == nil || *f.VisibleTokens != total {
						t.Fatalf("terminal=%s -> %s summary=%+v wire=%s", tc.finish, want, f, wire)
					}
					if tc.name == "parallel" {
						if strings.Count(wire, tool) != 2 || !strings.Contains(wire, "call_a") || !strings.Contains(wire, "call_b") {
							t.Fatal(wire)
						}
					} else if strings.Contains(wire, tool) || strings.Contains(wire, "call_a") || strings.Contains(wire, "call_b") || tc.finish == "stop" && !strings.Contains(wire, "done:") {
						t.Fatal(wire)
					}
				})
			}
		}
	}
}

func TestF4Rejection(t *testing.T) {
	for _, path := range []string{g5Chat, f4Responses, "/v1/messages", "/messages"} {
		for _, tc := range []struct {
			name   string
			status int
		}{{"choices", 400}, {"permission", 401}, {"budget", 429}, {"transport", 503}} {
			t.Run(tc.name+path, func(t *testing.T) {
				h, sent := fidelityHandler(t, false)
				h.cfg.Usage = usage.New("")
				e := e6Record(t, h)
				body := f4Request(path, "sync")
				want := 0
				switch tc.name {
				case "choices":
					body = `{"n":2,` + body[1:]
				case "permission":
					h.cfg.Live.Store(livecfg.Snapshot{APIKey: "fixture"})
				case "budget":
					h.SetBudgetLimit(1)
					h.budget.add(1, true)
				case "transport":
					want = 1
					h.cfg.Upstream.HTTP.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
						*sent = append(*sent, readUpstreamBody(r))
						return nil, io.ErrUnexpectedEOF
					})
				}
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest("POST", path, strings.NewReader(body)))
				f := e.Fidelity
				if w.Code != tc.status || !strings.Contains(w.Body.String(), `"error"`) || e.OK || len(*sent) != want || f == nil || f.UpstreamCalls != want || f.BilledTokens != nil || f.VisibleTokens != nil || e.HasCredit || e.TotalTokens != 0 {
					t.Fatalf("status=%d calls=%d event=%+v f=%+v %s", w.Code, len(*sent), e, f, w.Body)
				}
				if want != 0 {
					f4CheckInput(t, path, body, (*sent)[0])
				}
				if s, _ := h.cfg.Pool.Status("test"); s.InFlight != 0 {
					t.Fatal("lease not released")
				}
			})
		}
	}
}

func TestF4Replay(t *testing.T) {
	for _, mode := range []string{"sync", "stream", "pseudo"} {
		t.Run(mode, func(t *testing.T) {
			h, sent := fidelityHandler(t, false, okChatSSECredit, okChatSSECredit)
			h.cfg.PseudoStream, h.cfg.Usage = mode == "pseudo", usage.New("")
			e := e6Record(t, h)
			body := `{"store":true,` + f4Request(f4Responses, mode)[1:]
			wire := fidelityPost(t, h, f4Responses, body)
			if mode != "sync" {
				_, wire, _ = strings.Cut(wire, "event: response.completed\ndata: ")
				wire, _, _ = strings.Cut(wire, "\n")
			}
			obj := reqBody(t, wire)
			if mode != "sync" {
				obj = obj["response"].(map[string]any)
			}
			id := obj["id"].(string)
			if len(*sent) != 1 || obj["status"] != "completed" || id == "" {
				t.Fatal(wire)
			}
			f4CheckInput(t, f4Responses, body, (*sent)[0])
			g5Ledger(t, h, e, "test", 1, 105, .42)
			get := httptest.NewRecorder()
			h.ServeHTTP(get, httptest.NewRequest("GET", f4Responses+"/"+id, nil))
			if get.Code != 200 || reqBody(t, get.Body.String())["status"] != "completed" {
				t.Fatal(get.Body)
			}
			follow := strings.Replace(body, `"input":"hi"`, `"previous_response_id":"`+id+`","input":"next"`, 1)
			fidelityPost(t, h, f4Responses, follow)
			if len(*sent) != 2 || e.Fidelity.UpstreamCalls != 1 || e.TotalTokens != 105 || e.Fidelity.ReturnedFinish != "completed" {
				t.Fatal(e)
			}
			out := reqBody(t, (*sent)[1])
			msgs := out["messages"].([]any)
			if replayRoles(msgs) != "system,user,assistant,user" || out["prompt_cache_key"] != "client-key" {
				t.Fatal(out)
			}
			for i, text := range []string{"rule", "hi", "hi", "next"} {
				if msgs[i].(map[string]any)["content"] != text {
					t.Fatal(msgs)
				}
			}
		})
	}
}

func TestF4Disconnect(t *testing.T) {
	for path, terminal := range map[string]string{g5Chat: `"finish_reason":"stop"`, f4Responses: "event: response.completed", "/messages": "event: message_stop"} {
		for _, mode := range []string{"sync", "stream", "pseudo"} {
			t.Run(mode+path, func(t *testing.T) {
				h, sent := fidelityHandler(t, false, okChatSSECredit)
				h.cfg.PseudoStream, h.cfg.Usage = mode == "pseudo", usage.New("")
				e := e6Record(t, h)
				body := f4Request(path, mode)
				if path == f4Responses {
					body = `{"store":true,` + body[1:]
				}
				w := &e9Disconnect{ResponseWriter: httptest.NewRecorder(), terminal: terminal}
				if mode == "sync" {
					w.terminal = ""
				}
				h.ServeHTTP(w, httptest.NewRequest("POST", path, strings.NewReader(body)))
				if f := e.Fidelity; !w.failed || e.OK || len(*sent) != 1 || f.OriginalFinish != "stop" || f.ReturnedFinish != "" || f.VisibleTokens != nil || len(h.respStore.byID) != 0 {
					t.Fatalf("failed=%v calls=%d summary=%+v", w.failed, len(*sent), f)
				}
				f4CheckInput(t, path, body, (*sent)[0])
				g5Ledger(t, h, e, "test", 1, 105, .42)
			})
		}
	}
}

func TestF4HotReload(t *testing.T) {
	h, sent := fidelityHandler(t, false, segNarrateLeadIn, segNarrateContinue, segNarrateLeadIn)
	h.cfg.Policy = livecfg.Narration
	e := e6Record(t, h)
	h.cfg.Upstream.BeforeDispatch = func(context.Context, string) time.Duration {
		if len(*sent) == 0 {
			done := make(chan struct{})
			go func() { h.cfg.Live.Store(livecfg.Snapshot{NarrationOff: true}); close(done) }()
			<-done
		}
		return 0
	}
	body := `{"stream":true,` + agentBody[1:]
	first := fidelityPost(t, h, g5Chat, body)
	if len(*sent) != 2 || !slices.Contains(e.Fidelity.Changes, "narration") || e.Fidelity.UpstreamCalls != 2 || !strings.Contains(first, "400-600") {
		t.Fatalf("in-flight changed: %d %+v %s", len(*sent), e.Fidelity, first)
	}
	next := fidelityPost(t, h, g5Chat, body)
	if len(*sent) != 3 || e.Fidelity.UpstreamCalls != 1 || len(e.Fidelity.Changes) != 0 || strings.Contains(next, "400-600") {
		t.Fatalf("next: %d %+v %s", len(*sent), e.Fidelity, next)
	}
}
