package server

import (
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/auth"
)

func TestFidelityResponsePaths(t *testing.T) {
	const empty = `data: {"choices":[{"delta":{},"finish_reason":"stop"}]}` + "\n\ndata: [DONE]\n\n"
	for _, path := range []string{"stream", "pseudo", "sync"} {
		for _, tc := range []struct{ name, segment, content, finish string }{
			{"stop", testSeg2Text, "继续", "stop"}, {"empty", empty, "", "stop"}, {"thinking_stop", segReasoningOnlyStop, "先想一下", "stop"},
			{"thinking_length", segStarvedAllThinking, "想了很久", "length"}, {"length", testSeg1Text, "你好", "length"}, {"marker", segBrowserComplete, "::browser-complete", "stop"},
			{"tool", segToolOnlyToolCall, `"tool_calls":[`, "tool_calls"},
		} {
			t.Run(path+"/"+tc.name, func(t *testing.T) {
				h, reqs := fidelityHandler(t, false, tc.segment, testSeg2Text)
				h.cfg.PseudoStream = path == "pseudo"
				body := fmt.Sprintf(`{"model":"deepseek-v4.1-flash","max_tokens":512,"stream":%t,`, path != "sync") + narrateTools + `,` + narrateReqMessages + `}`
				out := fidelityPost(t, h, "/v1/chat/completions", body)
				if len(*reqs) != 1 || !strings.Contains(out, tc.content) || strings.Count(out, `"finish_reason":"`+tc.finish+`"`) != 1 {
					t.Fatalf("calls=%d: %s", len(*reqs), out)
				}
			})
		}
	}
}

func TestFidelityEmptyStreamNoReplay(t *testing.T) {
	for _, pseudo := range []bool{false, true} {
		for _, s := range []string{"", `data: {"error":{"code":11128,"message":"blocked by security policy"}}` + "\n\n"} {
			up, reqs := fakeContinueUpstream(t, func(i int) (int, string) {
				if i == 1 {
					return 200, s
				}
				return 200, testSeg2Text
			})
			h := NewHandler(Config{Upstream: up, Pool: testPoolWith(&auth.Auth{UID: "aa", AccessToken: "mock", ExpiresAt: 9999999999}, &auth.Auth{UID: "bb", AccessToken: "mock2", ExpiresAt: 9999999999}), PseudoStream: pseudo})
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(headKeepaliveStreamBody)))
			want := 502
			if s != "" {
				want = 400
			}
			if w.Code != want || len(*reqs) != 1 || !strings.Contains(w.Body.String(), `"error"`) {
				t.Errorf("pseudo=%v code=%d requests=%d %s", pseudo, w.Code, len(*reqs), w.Body)
			}
		}
	}
}
