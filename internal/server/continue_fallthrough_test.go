package server

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
)

// 关思考重发失败不能再按 length 续写，即使无限额且已有思考前缀。
func TestContinueSegmentFailureStops(t *testing.T) {
	for _, status := range []int{500, 403, 0} {
		name := http.StatusText(status)
		if status == 0 {
			name = "timeout"
		}
		t.Run(name, func(t *testing.T) {
			up, reqs := fakeContinueUpstream(t, func(call int) (int, string) {
				if call == 1 {
					return status, `{"msg":"rejected"}`
				}
				return 200, testSeg2Text
			})
			if status == 0 {
				up.HTTP.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
					*reqs = append(*reqs, readUpstreamBody(req))
					return nil, context.DeadlineExceeded
				})
			}
			body := `{"model":"glm-5.2","thinking":{"type":"enabled"},"messages":[{"role":"user","content":"hi"}]}`
			r := newTestContinueReader(t, up, body, io.NopCloser(strings.NewReader(segStarvedAllThinking)))
			defer r.Close()
			out, err := io.ReadAll(r)
			if err != nil {
				t.Fatal(err)
			}
			if len(*reqs) != 1 || !strings.Contains((*reqs)[0], `"disabled"`) {
				t.Fatalf("expected only starved retry, got %d: %v", len(*reqs), *reqs)
			}
			s := string(out)
			if strings.Count(s, `"finish_reason":`) != 1 || !strings.Contains(s, `"finish_reason":"length"`) || strings.Contains(s, "继续") || !strings.Contains(s, "想了很久") || !strings.HasSuffix(s, "data: [DONE]\n\n") || r.billedUsage()["total_tokens"] != float64(8202) {
				t.Fatalf("lost original terminal or usage: %s %v", s, r.billedUsage())
			}
		})
	}
}
