package server

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/misakano7545/workbuddy2api-panel/internal/auth"
)

func TestE1Replay(t *testing.T) {
	oldBackoff := rotateBackoffBase
	rotateBackoffBase = 0
	t.Cleanup(func() { rotateBackoffBase = oldBackoff })
	shortenAdvisoryResend(t)
	const refusal = `data: {"choices":[{"delta":{"refusal":"no"}}]}` + "\n\n"
	const rateFrame = `data: {"error":{"message":"rate limited","code":6004}}`
	const done = "\n\ndata: [DONE]\n\n"
	const rate = rateFrame + done
	const cut = `data: {"choices":[{"delta":{"content":"partial"}}]}` + "\n\n"
	const reasoning = `data: {"choices":[{"delta":{"reasoning_content":"thinking"}}]}` + "\n\n"
	const silent = `data: {"choices":[{"delta":{},"finish_reason":"length"}],"usage":{"completion_tokens":100}}` + "\n\ndata: [DONE]\n\n"
	for _, path := range []string{"stream", "pseudo", "sync"} {
		for _, tc := range []struct {
			name   string
			status int
			body   string
			want   int
		}{
			{"timeout", 0, "", 1},
			{"server", 502, "bad gateway", 1},
			{"busy500", 500, `{"code":11134,"retry_policy":{"retry":true,"retry_after":1}}`, 1},
			{"usage429", 429, `{"usage":{"completion_tokens":2}}`, 1},
			{"usage6004", 429, `{"code":6004,"usage":{"completion_tokens":2}}`, 1},
			{"roleHTTP", 429, `{"code":6004,"choices":[{"delta":{"role":"assistant"}}]}`, 1},
			{"unknownRate", 400, `{"code":60040,"msg":"rate limited"}`, 1},
			{"roundedRate", 400, `{"code":6004.0000000000001,"msg":"rate limited"}`, 1},
			{"nestedRate", 400, `{"code":6000,"msg":"rate limited","data":{"code":60040}}`, 1},
			{"unknownFrameRate", 200, strings.Replace(rate, "6004", "60040", 1), 1},
			{"fractionFrame", 200, `data: {"code":6004.5,"msg":"rate limited"}` + done, 1},
			{"roundedFrame", 200, `data: {"code":6004.0000000000001,"msg":"rate limited"}` + done, 1},
			{"roundedNested", 200, strings.Replace(rate, "6004", "6004.0000000000001", 1), 1},
			{"roundedBadID", 200, `data: {"code":6004.0000000000001,"requestId":17}` + done, 1},
			{"roundedNestedHTTP", 429, `{"error":{"code":6004.0000000000001}}`, 1},
			{"malformedChoices", 429, `{"code":6004,"choices":false}`, 1},
			{"roundedAdvisory", 400, strings.Replace(advisoryBody, `"11-128"`, `11128.0000000000001`, 1), 1},
			{"unknown422", 422, `{"code":11130,"msg":"too many tokens"}`, 1},
			{"unknown429", 429, `{"code":60040,"msg":"rate limited"}`, 1},
			{"blocked429", 429, `{"code":11128,"msg":"blocked by security policy"}`, 1},
			{"blockedNested429", 429, `{"error":{"code":11140,"message":"content failed safety review"}}`, 1},
			{"event429", 429, "event: message\n" + cut, 1},
			{"heartbeat429", 429, ": keepalive\n\n" + cut, 1},
			{"safeTopRate", 200, `data: {"code":6004,"msg":"rate limited"}` + done, 2},
			{"safeDisplayRate", 200, `data: {"code":6000,"displayMsg":"限流，请切换其他模型"}` + done, 2},
			{"safeUsageRate", 400, `{"code":6000,"msg":"限流，请切换其他模型"}`, 2},
			{"safeRate", 400, `{"code":6004,"msg":"rate limited"}`, 2},
			{"generated", 429, `{"error":{"code":6004,"generated":true}}`, 1},
			{"finish", 429, `{"code":6004,"choices":[{"finish_reason":"stop"}]}`, 1},
			{"busyTool", 429, `{"code":6021,"choices":[{"delta":{"tool_calls":[{}]}}]}`, 1},
			{"paramContent", 400, `{"code":11133,"content":"partial"}`, 1},
			{"advisoryRefusal", 400, strings.TrimSuffix(advisoryBody, "}") + `,"refusal":"no"}`, 1},
			{"unknownMessage", 400, `{"code":11130,"msg":"too many tokens"}`, 1},
			{"unknownParam", 400, `{"code":11130,"msg":"invalid request parameters"}`, 1},
			{"rejected6004", 429, `{"code":6004}`, 2},
			{"reasonEOF", 200, reasoning, 1},
			{"reasonRate", 200, reasoning + rate, 1},
			{"generatedFrame", 200, `data: {"error":{"code":6004,"message":"rate limited","generated":true}}` + "\n\n", 1},
			{"browserError", 200, strings.Replace(segBrowserComplete, `"usage":`, `"error":{"code":6004},"usage":`, 1), 1},
			{"unknownHTTP", 400, `{"code":11130}`, 1},
			{"adviceOnly", 400, `{"code":11130,"msg":"send it again"}`, 1},
			{"contentBlocked", 400, `{"code":11128,"msg":"blocked by security policy; do not send it again"}`, 1},
			{"empty", 200, "", 1},
			{"unknown", 200, `data: {"error":{"message":"boom","code":11130}}` + "\n\n", 1},
			{"cut", 200, cut, 1},
			{"late", 200, cut + rate, 1},
			{"tool", 200, `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"a"}]}}]}` + "\n\n" + rate, 1},
			{"refusal", 200, refusal + rate, 1},
			{"terminal", 200, `data: {"choices":[{"delta":{},"finish_reason":"stop"}]}` + "\n\n" + rate, 1},
			{"bundledUsage", 200, `data: {"code":6004,"msg":"limited","usage":{"completion_tokens":2}}` + "\n\n", 1},
			{"usage", 200, `data: {"usage":{"completion_tokens":2}}` + "\n\n" + rate, 1},
			{"roleRate", 200, `data: {"choices":[{"delta":{"role":"assistant"}}]}` + "\n\n" + rate, 1},
			{"priorGenerated", 200, `data: {"generated":true}` + "\n\ndata: {}\n\n" + rate, 1},
			{"gluedGenerated", 200, `data: {}{"generated":true}` + "\n\n" + rate, 1},
			{"gluedAfterRate", 200, rateFrame + `{"generated":true}` + done, 1},
			{"gluedRoleAfterRate", 200, rateFrame + `{"choices":[{"delta":{"role":"assistant"}}]}` + done, 1},
			{"badChoices", 200, `data: {"choices":{"delta":{"role":"assistant"}},"error":{"code":6004}}` + done, 1},
			{"brokenFrame", 200, `data: {"choices":[{"delta":{"content":"partial"}}` + "\n\n" + rate, 1},
			{"multiline", 200, `data: {"choices":[` + "\n" + `data: {"delta":{"content":"partial"}}]}` + "\n\n" + rate, 1},
			{"conflictingFinish", 200, `data: {"choices":[{"delta":{},"finish_reason":"content_filter"}]}` + "\n\n" + silent, 1},
			{"rate", 200, rate, 2},
			{"blocked", 400, `{"code":11158,"msg":"model [m] is not allowed for user type [personal_free_user]"}`, 2},
			{"hostedRate", 200, rate, 1},
			{"hostedHTTP", 429, `{"code":6004}`, 1},
			{"hostedAdvisory", 400, advisoryBody, 1},
			{"hostedParam", 400, `{"code":11133}`, 1},
			{"hostedBusy", 429, `{"code":6021}`, 1},
			{"rescue", 200, silent, 2},
			{"failedRescue", 200, segStarvedAllThinking, 2},
		} {
			name := tc.name
			if path == "sync" {
				switch tc.name {
				case "rescue":
					name, tc.body, tc.want = "refusalStarved", refusal+silent, 1
				case "failedRescue":
					name, tc.body, tc.want = "refusalBrowser", refusal+segBrowserComplete, 1
				}
			}
			t.Run(path+"/"+name, func(t *testing.T) {
				body := fmt.Sprintf(`{"model":"deepseek-v4.1-flash","stream":%t,"messages":[{"role":"user","content":"hello"}]}`, path != "sync")
				switch name {
				case "refusalStarved", "reasonEOF", "reasonRate", "conflictingFinish":
					body = strings.Replace(body, `"messages"`, `"max_tokens":100,"messages"`, 1)
				case "refusalBrowser", "browserError":
					body = browserCompleteAgentBody
				}
				calls := 0
				up := newFakeUpstream(t, func(string) (int, string, bool) {
					calls++
					if calls == 1 {
						return tc.status, tc.body, tc.status == 200
					}
					if calls == 2 && tc.name == "rescue" {
						return 200, rate, true
					}
					if calls == 2 && tc.name == "failedRescue" {
						return 502, "oops", false
					}
					return 200, sseOK, true
				})
				if tc.status == 0 {
					up.HeaderTimeout = 10 * time.Millisecond
					up.HTTP.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
						calls++
						io.Copy(io.Discard, r.Body)
						r.Body.Close()
						<-r.Context().Done()
						return nil, r.Context().Err()
					})
				}
				p := testPoolWith(&auth.Auth{UID: "a", AccessToken: "mock", ExpiresAt: 9999999999}, &auth.Auth{UID: "b", AccessToken: "mock2", ExpiresAt: 9999999999})
				h := NewHandler(Config{Pool: p, Upstream: up, PseudoStream: path == "pseudo", Policy: continuationTestPolicy, BusyRetry: true, BusyWaitMax: time.Millisecond, MaxRotate: 2})
				w := httptest.NewRecorder()
				req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body))
				if strings.HasPrefix(tc.name, "hosted") {
					h.serveChat(w, req, func(_ context.Context, b []byte, _ string) (hostedResult, error) { return hostedResult{body: b}, nil })
				} else {
					h.ServeHTTP(w, req)
				}
				if path == "sync" && strings.HasPrefix(tc.body, refusal) && !strings.Contains(w.Body.String(), `"refusal":"no"`) {
					t.Fatalf("lost refusal: %s", w.Body)
				}
				if path == "sync" && strings.HasPrefix(name, "reason") && (!strings.Contains(w.Body.String(), `"reasoning_content":"thinking"`) || !strings.Contains(w.Body.String(), `"finish_reason":"length"`)) {
					t.Errorf("lost partial reasoning or interruption: %s", w.Body)
				}
				if path == "sync" && name == "conflictingFinish" && !strings.Contains(w.Body.String(), `"finish_reason":"content_filter"`) {
					t.Errorf("lost content filter: %s", w.Body)
				}
				wantSecondAnswer := tc.want == 2 && tc.name != "rescue" && tc.name != "failedRescue"
				if calls != tc.want || p.InFlight("a")+p.InFlight("b") != 0 || strings.Contains(w.Body.String(), "你好") != wantSecondAnswer {
					t.Fatalf("calls=%d want %d, leases=%d/%d, status=%d body=%s", calls, tc.want, p.InFlight("a"), p.InFlight("b"), w.Code, w.Body)
				}
			})
		}
	}
}
