package server

import (
	"io"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestE7StreamCut(t *testing.T) {
	cut := `data: {"choices":[{"index":0,"delta":{"content":"半截"}}],"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}` + "\n\n"
	for _, tc := range []struct {
		name  string
		segs  []string
		calls int
		total int64
		text  string
	}{
		{"main", []string{cut, sseOK}, 1, 4, "半截"},
		{"second", []string{testSeg1Text, cut, sseOK}, 2, 19, "半截"},
		{"emptySecond", []string{testSeg1Text, "", sseOK}, 2, 15, "世界"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, reqs := scriptedChatHandler(t, tc.segs...)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(headKeepaliveStreamBody)))
			s := w.Body.String()
			_, _, total := bookedTokens(t, h)
			if len(*reqs) != tc.calls || total != tc.total || !strings.Contains(s, tc.text) || strings.Count(s, "upstream_stream_interrupted") != 1 || strings.Contains(s, `"finish_reason":"stop"`) {
				t.Fatalf("calls=%d total=%d response=%s", len(*reqs), total, s)
			}
		})
	}
}

func TestE7TerminalVeto(t *testing.T) {
	for _, tc := range []struct{ name, choice, want string }{
		{"delta", `"delta":{"refusal":"denied"}`, "denied"},
		{"message", `"message":{"refusal":"denied"}`, "denied"},
		{"compact", `"delta":{"refusal":"denied"}`, "denied"},
		{"filter", `"finish_reason":"content_filter"`, "content_filter"},
		{"stop", `"finish_reason":"stop"`, "stop"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frame := `data: {"choices":[{"index":0,` + tc.choice + "}]}\n\n"
			if tc.name == "compact" {
				frame = strings.Replace(frame, "data: ", "data:", 1)
			}
			up, reqs := fakeContinueUpstream(t, func(int) (int, string) { return 200, testSeg2Text })
			r := newTestContinueReader(t, up, headKeepaliveStreamBody, io.NopCloser(strings.NewReader(frame+testSeg1Text)))
			defer r.Close()
			out, err := io.ReadAll(r)
			if err != nil || len(*reqs) != 0 || !strings.Contains(string(out), tc.want) || r.billedUsage()["total_tokens"] != float64(15) {
				t.Fatalf("calls=%d err=%v out=%s billed=%v", len(*reqs), err, out, r.billedUsage())
			}
		})
	}
}
