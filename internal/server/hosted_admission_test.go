package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/misakano7545/workbuddy2api-panel/internal/auth"
	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
	"github.com/misakano7545/workbuddy2api-panel/internal/ratelimit"
	"github.com/misakano7545/workbuddy2api-panel/internal/session"
)

const hostedSearchRequest = `{"model":"glm-5.2","input":"hi","tools":[{"type":"web_search"}]}`

func postHostedSearch(h *Handler, extra string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{`+extra+hostedSearchRequest[1:])))
	return w
}

func TestHostedRequestError(t *testing.T) {
	for _, status := range []int{400, 200, 502} {
		h := newSearchToolHandler(&searchToolFake{})
		calls := 0
		h.cfg.Upstream = newFakeUpstream(t, func(string) (int, string, bool) {
			calls++
			if status == 200 {
				return status, `data: {"error":{"message":"prompt is too long: 300000 tokens > 200000 maximum","code":11115}}` + "\n\ndata: [DONE]\n\n", true
			}
			if status == 502 {
				return status, `{"code":502,"msg":"gateway error"}`, false
			}
			return status, `{"code":11115,"msg":"prompt is too long: 300000 tokens > 200000 maximum"}`, false
		})
		w := postHostedSearch(h, "")
		want, code := 400, "prompt_too_long"
		if status == 502 {
			want, code = 502, "hosted_tool_error"
		}
		if w.Code != want || !strings.Contains(w.Body.String(), code) || calls != 1 || h.cfg.Pool.InFlight("c1") != 0 {
			t.Errorf("upstream=%d calls=%d status=%d %s", status, calls, w.Code, w.Body)
		}
	}
}

func TestHostedProbeFrames(t *testing.T) {
	const partial = `data: {"choices":[{"delta":{"content":"partial","reasoning_content":"thought"}}]}` + "\n\n"
	const done = "\n\ndata: [DONE]\n\n"
	for _, tc := range []struct {
		frame  string
		status int
		code   string
	}{
		{partial + `data: {"error":{"message":"too long","code":11115}}`, 400, "prompt_too_long"},
		{`data: {"choices":[],"usage":{"total_tokens":2}}`, 502, "hosted_tool_error"},
		{`data: {"choices":[{"delta":{"role":"assistant"}}]}`, 502, "hosted_tool_error"},
		{partial + `data: {"choices":[{"finish_reason":"content_filter"}]}` + "\n\n" + `data: {"choices":[{"finish_reason":"stop"}]}`, 502, "hosted_tool_error"},
	} {
		f := &searchToolFake{streams: []string{tc.frame + done}}
		h := newSearchToolHandler(f)
		w := postHostedSearch(h, `"store":true,`)
		if w.Code != tc.status || !strings.Contains(w.Body.String(), tc.code) || f.chatCalls != 1 || len(f.searchQ) != 0 || len(h.respStore.byID) != 0 {
			t.Errorf("want %d %s, got %d calls=%d %s", tc.status, tc.code, w.Code, f.chatCalls, w.Body)
		}
	}
	f := &searchToolFake{streams: []string{partial + `data: {"choices":[{"message":{"content":"partial","reasoning_content":"thought","refusal":"refused"},"finish_reason":"content_filter"}]}` + done}}
	w := postHostedSearch(newSearchToolHandler(f), "")
	out := w.Body.String()
	if w.Code != 200 || f.chatCalls != 1 || !strings.Contains(out, `"refusal":"refused"`) || !strings.Contains(out, `"text":"partial"`) || !strings.Contains(out, `"text":"thought"`) || !strings.Contains(out, "content_filter") {
		t.Errorf("mixed delta/message: calls=%d %s", f.chatCalls, out)
	}
}

func TestHostedPreflight(t *testing.T) {
	for _, mode := range []string{"custom", "append"} {
		f := &searchToolFake{}
		h := newSearchToolHandler(f)
		h.cfg.Policy |= livecfg.Prompt
		h.cfg.PromptMode, h.cfg.PromptText = mode, "admin-rule"
		w := postHostedSearch(h, `"instructions":"client-rule",`)
		if w.Code != 200 || len(f.chatBodies) != 2 {
			t.Errorf("%s: status=%d chats=%d", mode, w.Code, len(f.chatBodies))
		}
		for i, b := range f.chatBodies {
			if strings.Count(b, "admin-rule") != 1 || strings.Contains(b, "client-rule") != (mode == "append") {
				t.Errorf("%s: wrong prompt on call %d", mode, i+1)
			}
		}
	}
	for _, hidden := range []bool{true, false} {
		f := &pipeFake{imgResp: func(int) (int, string, error) { return 200, pipeImageOK, nil }}
		h := f.handler("c1")
		if hidden {
			h.cfg.ModelsHidden = []string{defaultImageModel}
		} else {
			h.cfg.Upstream.MarkModelGone(resolveModel(defaultImageModel))
		}
		w := postImageToolReq(context.Background(), h, false)
		if w.Code != 400 || !strings.Contains(w.Body.String(), "model_unavailable") || f.chatCalls.Load() != 0 || f.imgCalls.Load() != 0 {
			t.Errorf("hidden=%t status=%d chats=%d images=%d", hidden, w.Code, f.chatCalls.Load(), f.imgCalls.Load())
		}
	}
	f := &routeFake{cnCatalog: strings.ReplaceAll(routeCatalog("glm-5.2", "deepseek-v4.1-flash"), `"maxInputTokens"`, `"supportsReasoning":false,"supportsToolCall":true,"maxInputTokens"`)}
	h := routeTestHandler(t, f, nil, nil, false)
	h.cfg.Policy = livecfg.HostedSearch
	if _, err := h.cfg.Upstream.FetchModels(&auth.Auth{UID: "c1", AccessToken: "at", Domain: "www.codebuddy.cn"}); err != nil {
		t.Fatal(err)
	}
	for _, extra := range []string{`"thinking":{"type":"enabled"},`, `"reasoning":{"effort":"high"},`, `"reasoning":{"summary":"detailed"},`, `"reasoning_effort":"none",`} {
		f.reset()
		w := postHostedSearch(h, extra)
		if strings.Contains(extra, "none") {
			if w.Code != 200 || len(f.hosts) != 1 {
				t.Errorf("off: status=%d calls=%d", w.Code, len(f.hosts))
			}
		} else if w.Code != 400 || len(f.hosts) != 0 {
			t.Errorf("%s status=%d calls=%d", extra, w.Code, len(f.hosts))
		}
	}
	h.cfg.Policy |= livecfg.Thinking
	f.reset()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(strings.Replace(hostedSearchRequest, "glm-5.2", "deepseek-v4.1-flash", 1))))
	if w.Code != 400 || len(f.hosts) != 0 {
		t.Errorf("injected thinking: status=%d calls=%d", w.Code, len(f.hosts))
	}
}

func TestHostedSizeBeforeDispatch(t *testing.T) {
	large := strings.Repeat("x", 2500)
	for _, tc := range []struct {
		name, first     string
		limit           int64
		chats, searches int
	}{
		{"declaration", webSearchCallStream(), 100, 0, 0},
		{"query", strings.Replace(webSearchCallStream(), "玉林 电梯 维保", large, 1), 2000, 1, 0},
		{"result", parallelSearchStream("call_2"), 2000, 1, 1},
	} {
		f := &searchToolFake{streams: []string{tc.first}}
		h := newSearchToolHandler(f)
		h.cfg.Shape.MaxBytes = tc.limit
		orig := h.cfg.Upstream.HTTP.Transport
		h.cfg.Upstream.HTTP.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			resp, err := orig.RoundTrip(r)
			if err == nil && strings.HasSuffix(r.URL.Path, "/search") {
				raw, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				resp.Body = io.NopCloser(strings.NewReader(strings.Replace(string(raw), "每年一次年度综合检查", large, 1)))
			}
			return resp, err
		})
		w := postHostedSearch(h, "")
		if w.Code != 413 || f.chatCalls != tc.chats || len(f.searchQ) != tc.searches {
			t.Errorf("%s status=%d chats=%d searches=%d", tc.name, w.Code, f.chatCalls, len(f.searchQ))
		}
	}
	f := &pipeFake{probe: strings.Replace(imageToolCallStream(), "中秋电梯广告图", large, 1), imgResp: func(int) (int, string, error) { return 200, pipeImageOK, nil }}
	h := f.handler("c1")
	h.cfg.Shape.MaxBytes = 2000
	w := postImageToolReq(context.Background(), h, false)
	used, _, _, _ := h.budget.snapshot()
	if w.Code != 413 || f.chatCalls.Load() != 1 || f.imgCalls.Load() != 0 || used != 0 {
		t.Errorf("status=%d chats=%d images=%d used=%g", w.Code, f.chatCalls.Load(), f.imgCalls.Load(), used)
	}
}

// The limit applies to JSON including added session, cache and trace fields, before gzip.
func TestHostedPreparedSize(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit int64
		query int
		chats int
	}{
		{"probe", 700, 0, 0},
		{"receipt", 1400, 750, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &searchToolFake{streams: []string{strings.Replace(webSearchCallStream(), "玉林 电梯 维保", strings.Repeat("a", tc.query+1), 1)}}
			h := newSearchToolHandler(f)
			h.cfg.Shape.MaxBytes = tc.limit
			w := postHostedSearch(h, "")
			if w.Code != 413 || f.chatCalls != tc.chats || len(f.searchQ) != 0 || h.cfg.Pool.InFlight("c1") != 0 {
				t.Errorf("status=%d chats=%d searches=%d", w.Code, f.chatCalls, len(f.searchQ))
			}
		})
	}
	f := &pipeFake{probe: strings.Replace(imageToolCallStream(), "中秋电梯广告图", strings.Repeat("a", 750), 1), imgResp: func(int) (int, string, error) { return 200, pipeImageOK, nil }}
	h := f.handler("c1")
	h.cfg.MaxPayloadBytes = 1400
	w := postImageToolReq(context.Background(), h, false)
	used, _, _, _ := h.budget.snapshot()
	if w.Code != 413 || f.chatCalls.Load() != 1 || f.imgCalls.Load() != 0 || used != 0 {
		t.Errorf("status=%d chats=%d images=%d used=%g", w.Code, f.chatCalls.Load(), f.imgCalls.Load(), used)
	}
}

func TestHostedMinimumReceipt(t *testing.T) {
	// Measure the actual next probe, with its smallest possible successful search receipt.
	f := &searchToolFake{}
	w := postHostedSearch(newSearchToolHandler(f), "")
	if w.Code != 200 || len(f.chatBodies) != 2 {
		t.Fatal("missing next probe")
	}
	obj := reqBody(t, f.chatBodies[1])
	msgs := obj["messages"].([]any)
	msgs[len(msgs)-1].(map[string]any)["content"] = "检索「」的结果："
	minBody, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	f = &searchToolFake{}
	h := newSearchToolHandler(f)
	h.cfg.Shape.MaxBytes = int64(len(minBody) - 1)
	w = postHostedSearch(h, "")
	if w.Code != 413 || f.chatCalls != 1 || len(f.searchQ) != 0 {
		t.Errorf("limit=%d status=%d chats=%d searches=%d", h.cfg.Shape.MaxBytes, w.Code, f.chatCalls, len(f.searchQ))
	}
}

func TestHostedProbeLease(t *testing.T) {
	h := newSearchToolHandler(&searchToolFake{})
	h.cfg.Pool.SetMaxInFlight(1)
	started, release := make(chan struct{}, 2), make(chan struct{})
	h.cfg.Upstream.HTTP.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		started <- struct{}{}
		<-release
		return &http.Response{StatusCode: 200, Header: sseHdr(), Body: io.NopCloser(strings.NewReader(sseOK))}, nil
	})
	run := func() <-chan error {
		done := make(chan error, 1)
		go func() {
			_, err := h.probeOnce(searchContext(), "cn", "glm-5.2", webSearchToolName, []byte(searchChat))
			done <- err
		}()
		return done
	}
	first := run()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("first probe did not start")
	}
	if h.cfg.Pool.InFlight("c1") != 1 {
		t.Error("probe did not hold a lease")
	}
	second := run()
	select {
	case <-started:
		t.Error("second probe exceeded limit")
	case err := <-second:
		if err == nil {
			t.Error("unreserved success")
		}
		second = nil
	case <-time.After(3 * time.Second):
		t.Error("second probe hung")
	}
	close(release)
	if second != nil {
		<-second
	}
	if err := <-first; err != nil || h.cfg.Pool.InFlight("c1") != 0 {
		t.Fatal("lease not released", err)
	}
	tr := newSwitchTracker(t, ratelimit.OrderAccountFirst, nil, func() []ratelimit.UsageRow {
		return []ratelimit.UsageRow{{Realm: "cn", UID: "u1", Model: "m1", Tokens: 200_000_000}}
	})
	up := &switchUpstream{replies: []struct {
		status int
		body   string
	}{{200, sseOK}}}
	h = newSwitchHandler(tr, up.client(), 1)
	h.cfg.Pool.SetAccountPriority(map[string]int{"u1": 1})
	if _, err := h.probeOnce(searchContext(), "cn", "m1", webSearchToolName, []byte(strings.Replace(searchChat, "glm-5.2", "m1", 1))); err != nil || len(up.calls) != 1 || up.calls[0].auth != "Bearer at-u2" {
		t.Fatal("quota exclusion", up.calls, err)
	}
}

func TestHostedAnswerAccount(t *testing.T) {
	f := &searchToolFake{streams: []string{strings.Replace(sseOK, `"total_tokens":2`, `"total_tokens":2,"credit":1.25`, 1)}}
	h := newSwitchHandler(nil, f.client(), 1)
	h.cfg.Policy = livecfg.HostedSearch
	h.cfg.Pool.SetAccountPriority(map[string]int{"u1": 1})
	h.cfg.Session = session.New(session.Config{TTL: time.Minute, Store: newBindStore(), Available: func() []string { return []string{"u1", "u2"} }})
	h.cfg.Session.Bind("conv-1", "u2")
	w := postHostedSearch(h, `"metadata":{"conversation_id":"conv-1"},`)
	st, _ := h.cfg.Pool.Status("u2")
	used, _, _, _ := h.budget.snapshot()
	if w.Code != 200 || w.Header().Get("X-Wb-Account") != "u2" || f.chatCalls != 1 || st.SuccessCount != 1 || st.InFlight != 0 || used != 1.25 {
		t.Errorf("status=%d account=%q calls=%d successes=%d inFlight=%d used=%g", w.Code, w.Header().Get("X-Wb-Account"), f.chatCalls, st.SuccessCount, st.InFlight, used)
	}
}

func TestHostedEmptyAnswerReplay(t *testing.T) {
	for _, stream := range []bool{false, true} {
		for _, finish := range []string{"stop", "content_filter", "length"} {
			first := strings.NewReplacer(`"stop"`, `"`+finish+`"`, `"content":"你好"`, `"content":""`).Replace(sseOK)
			if finish == "stop" {
				first = sseReasoningOnly
			}
			f := &searchToolFake{streams: []string{first, sseOK}}
			h := newSearchToolHandler(f)
			w := postHostedSearch(h, `"store":true,"stream":`+strconv.FormatBool(stream)+`,`)
			if w.Code != 200 || len(h.respStore.byID) != 1 || f.chatCalls != 1 || !strings.Contains(w.Body.String(), `"role":"assistant"`) {
				t.Errorf("stream=%t %s: status=%d calls=%d missing assistant or archive", stream, finish, w.Code, f.chatCalls)
				continue
			}
			for id, rec := range h.respStore.byID {
				if (rec.status == "completed") != (finish == "stop") {
					t.Errorf("%s status=%s", finish, rec.status)
				}
				fidelityPost(t, h, "/v1/responses", `{"model":"glm-5.2","store":false,"previous_response_id":"`+id+`","input":"next"}`)
				msgs := reqBody(t, f.chatBodies[1])["messages"].([]any)
				if len(msgs) != 3 || msgs[1].(map[string]any)["role"] != "assistant" || finish == "stop" && !strings.Contains(f.chatBodies[1], "先想清楚需求") {
					t.Errorf("stream=%t %s history=%v", stream, finish, msgs)
				}
			}
		}
	}
}

func TestHostedTerminal(t *testing.T) {
	for _, stream := range []bool{false, true} {
		for _, tc := range []struct{ first, want, stop string }{
			{sseOK, "你好", "end_turn"},
			{strings.Replace(sseOK, `"content":"你好"`, `"refusal":"refused","reasoning_content":"thought"`, 1), `"refusal":"refused"`, "refusal"},
			{strings.Replace(sseOK, `"stop"`, `"content_filter"`, 1), "content_filter", "refusal"},
			{strings.Replace(sseOK, `"stop"`, `"length"`, 1), "max_output_tokens", "max_tokens"},
		} {
			f := &searchToolFake{streams: []string{tc.first, testSeg2Text}}
			h := newSearchToolHandler(f)
			w := postHostedSearch(h, `"store":true,"stream":`+strconv.FormatBool(stream)+`,`)
			out := w.Body.String()
			if w.Code != 200 || f.chatCalls != 1 || len(f.searchQ) != 0 || !strings.Contains(out, tc.want) || !strings.Contains(out, `"total_tokens":2`) || len(h.respStore.byID) != 1 {
				t.Errorf("responses %s stream=%t chats=%d: %s", tc.want, stream, f.chatCalls, out)
			}
			if strings.Contains(tc.want, "refused") {
				if stream && !strings.Contains(out, "event: response.refusal.done") {
					t.Error("missing refusal event")
				}
				for id := range h.respStore.byID {
					fidelityPost(t, h, "/v1/responses", `{"model":"glm-5.2","store":false,"previous_response_id":"`+id+`","input":"next"}`)
					if !strings.Contains(f.chatBodies[len(f.chatBodies)-1], "refused") {
						t.Error("refusal lost on replay")
					}
				}
			}
			f = &searchToolFake{streams: []string{tc.first, testSeg2Text}}
			out = fidelityPost(t, newSearchToolHandler(f), "/messages", strings.Replace(messagesBodyWithTools(msgSearch), `"stream":true`, `"stream":`+strconv.FormatBool(stream), 1))
			if f.chatCalls != 1 || len(f.searchQ) != 0 || !strings.Contains(out, `"stop_reason":"`+tc.stop+`"`) || strings.Contains(tc.want, "refused") && !strings.Contains(out, "refused") {
				t.Errorf("messages %s stream=%t chats=%d: %s", tc.want, stream, f.chatCalls, out)
			}
			img := &pipeFake{probe: tc.first}
			w = postImageToolReq(context.Background(), img.handler("c1"), stream)
			if w.Code != 200 || img.chatCalls.Load() != 1 || img.imgCalls.Load() != 0 || !strings.Contains(w.Body.String(), tc.want) {
				t.Errorf("images %s stream=%t chats=%d: %s", tc.want, stream, img.chatCalls.Load(), w.Body)
			}
		}
	}
}
