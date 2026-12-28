package server

import (
	"context"
	"fmt"
	"math"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
	"github.com/misakano7545/workbuddy2api-panel/internal/reqlog"
	"github.com/misakano7545/workbuddy2api-panel/internal/usage"
)

const g5Chat = "/v1/chat/completions"

func g5Ledger(t *testing.T, h *Handler, e *reqlog.Event, uid string, calls, total int64, credit float64) {
	t.Helper()
	s, ok := h.cfg.Pool.Status(uid)
	u := h.cfg.Usage.SnapshotWindow(usage.Window{}, nil, nil).Totals
	spent, _, _, _ := h.budget.snapshot()
	if !ok || int64(e.Fidelity.UpstreamCalls) != calls || s.TokenUsage.RequestCount != calls || u.Requests != calls ||
		s.TokenUsage.TotalTokens != total || u.TotalTokens != total || e.TotalTokens != total ||
		e.Credit != credit || u.Credits != credit || spent != credit || credit > 0 && !e.HasCredit {
		t.Fatalf("transport=%d ledger=%+v usage=%+v event=%+v budget=%v", calls, s.TokenUsage, u, e, spent)
	}
}

func TestG5Delivery(t *testing.T) {
	for _, mode := range []string{"sync", "stream", "pseudo"} {
		for _, tc := range []struct{ path, body, terminal string }{
			{g5Chat, testContinueBody, "stop"},
			{"/v1/responses", `{"model":"glm-5.2","input":"hi"}`, "completed"},
			{"/v1/messages", `{"model":"glm-5.2","max_tokens":20,"messages":[{"role":"user","content":"hi"}]}`, "end_turn"},
		} {
			t.Run(mode+tc.path, func(t *testing.T) {
				h, sent := fidelityHandler(t, false, okChatSSECredit)
				h.cfg.PseudoStream, h.cfg.Usage = mode == "pseudo", usage.New("")
				e := e6Record(t, h)
				wire := fidelityPost(t, h, tc.path, fmt.Sprintf(`{"stream":%t,%s`, mode != "sync", tc.body[1:]))
				f := e.Fidelity
				if !e.OK || len(*sent) != 1 || sentModel(t, (*sent)[0]) != e.Model || e.Realm != "cn" || e.Attempts != 1 ||
					f.OriginalFinish != "stop" || f.ReturnedFinish != tc.terminal || !strings.Contains(wire, `"`+tc.terminal+`"`) ||
					f.BilledTokens == nil || *f.BilledTokens != 105 || f.VisibleTokens == nil || *f.VisibleTokens != 105 ||
					f.MissingUsage != 0 || len(f.Changes) != 0 || e.CacheHitTokens != 90 || e.CacheMissTokens != 10 {
					t.Fatalf("wire=%s event=%+v fidelity=%+v", wire, e, f)
				}
				g5Ledger(t, h, e, "test", int64(len(*sent)), 105, .42)
			})
		}
	}
}

func TestG5Segments(t *testing.T) {
	first := strings.Replace(testSeg1Text, `"total_tokens":15`, `"total_tokens":15,"credit":0.25`, 1)
	second := strings.Replace(testSeg2Text, `"total_tokens":27`, `"total_tokens":27,"credit":0.5`, 1)
	for _, pseudo := range []bool{true, false} {
		h, sent := scriptedChatHandler(t, first, second)
		h.cfg.PseudoStream, h.cfg.Usage = pseudo, usage.New("")
		e := e6Record(t, h)
		wire := fidelityPost(t, h, g5Chat, `{"stream":true,`+testContinueBody[1:])
		g5Ledger(t, h, e, "u1", int64(len(*sent)), 42, .75)
		s, _ := h.cfg.Pool.Status("u1")
		f := e.Fidelity
		if len(*sent) != 2 || e.Attempts != 1 || len(s.ModelCosts) != 1 || s.ModelCosts[0].Samples != 2 ||
			f.SemanticRetries != 1 || f.OriginalFinish != "length" || f.ReturnedFinish != "stop" ||
			f.VisibleTokens == nil || *f.VisibleTokens != 32 || !strings.Contains(wire, `"total_tokens":32`) ||
			f.BilledTokens == nil || *f.BilledTokens != 42 || !slices.Contains(f.Changes, "length") {
			t.Fatalf("pseudo=%v costs=%+v fidelity=%+v wire=%s", pseudo, s.ModelCosts, f, wire)
		}
	}
}

func TestG5Hosted(t *testing.T) {
	probe := strings.Replace(webSearchCallStream(), "data: [DONE]", `data: {"usage":{"total_tokens":11,"credit":0.25}}`+"\n\ndata: [DONE]", 1)
	for _, limit := range []int{1, 2} {
		fake := &searchToolFake{streams: []string{probe, sseOK}}
		h := newSearchToolHandler(fake)
		h.cfg.Usage = usage.New("")
		e := e6Record(t, h)
		body := strings.Replace(hostedSearchRequest, `"type":"web_search"`, fmt.Sprintf(`"type":"web_search","max_uses":%d`, limit), 1)
		fidelityPost(t, h, "/v1/responses", body)
		g5Ledger(t, h, e, "c1", int64(fake.chatCalls), 13, .25)
		if f := e.Fidelity; fake.chatCalls != 2 || len(fake.searchQ) != 1 || e.Attempts != 1 || f.ProbeCalls != limit || f.HostedToolCalls != 1 ||
			f.OriginalFinish != "stop" || f.ReturnedFinish != "completed" || f.VisibleTokens == nil || *f.VisibleTokens != 2 ||
			f.BilledTokens == nil || *f.BilledTokens != 13 {
			t.Fatalf("hosted: %+v", f)
		}
	}
}

func TestG5UnknownAndZero(t *testing.T) {
	for _, mode := range []string{"sync", "stream", "pseudo"} {
		for _, u := range []string{`{}`, `{"prompt_tokens":4}`, `{"prompt_tokens":-1,"completion_tokens":4}`, `{"total_tokens":0}`, `{"total_tokens":2.5,"credit":-1}`} {
			h, _ := fidelityHandler(t, false, `data: {"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}],"usage":`+u+"}\n\ndata: [DONE]\n\n")
			h.cfg.PseudoStream = mode == "pseudo"
			e := e6Record(t, h)
			fidelityPost(t, h, g5Chat, fmt.Sprintf(`{"stream":%t,%s`, mode != "sync", testContinueBody[1:]))
			f := e.Fidelity
			if u == `{"total_tokens":0}` {
				if f.VisibleTokens == nil || *f.VisibleTokens != 0 || f.BilledTokens == nil || *f.BilledTokens != 0 || f.MissingUsage != 0 {
					t.Errorf("%s zero: %+v", mode, f)
				}
			} else if f.VisibleTokens != nil || f.BilledTokens != nil || f.MissingUsage != 1 || e.HasCredit || e.TotalTokens != 0 {
				t.Errorf("%s %s: %+v event=%+v", mode, u, f, e)
			}
		}
	}
}

func TestG5MessagesVisibleUsage(t *testing.T) {
	// Messages 只返回拆分的输入输出，不会把上游单独给出的 total 发给客户端。
	for _, mode := range []string{"sync", "stream", "pseudo"} {
		h, _ := fidelityHandler(t, false, `data: {"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}],"usage":{"total_tokens":9}}`+"\n\ndata: [DONE]\n\n")
		h.cfg.PseudoStream = mode == "pseudo"
		e := e6Record(t, h)
		wire := fidelityPost(t, h, "/messages", fmt.Sprintf(`{"model":"glm-5.2","stream":%t,"max_tokens":20,"messages":[{"role":"user","content":"hi"}]}`, mode != "sync"))
		if f := e.Fidelity; f.VisibleTokens != nil || f.BilledTokens == nil || *f.BilledTokens != 9 || strings.Contains(wire, `"total_tokens"`) {
			t.Errorf("%s wire=%s fidelity=%+v", mode, wire, f)
		}
	}
}

func TestG5NoDispatch(t *testing.T) {
	for _, cancelBeforeDispatch := range []bool{false, true} {
		h, sent := fidelityHandler(t, false, sseOK)
		h.cfg.Usage = usage.New("")
		e := e6Record(t, h)
		ctx, cancel := context.WithCancel(t.Context())
		body := `{"n":2,` + testContinueBody[1:]
		if cancelBeforeDispatch {
			body = testContinueBody
			h.cfg.Live.Store(livecfg.Snapshot{ModelAliases: livecfg.NormalizeModelAliases([]string{"glm-5.2=other"})})
			h.cfg.Upstream.BeforeDispatch = func(context.Context, string) time.Duration { cancel(); return 0 }
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequestWithContext(ctx, "POST", g5Chat, strings.NewReader(body)))
		cancel()
		if f := e.Fidelity; len(*sent) != 0 || f.VisibleTokens != nil || f.BilledTokens != nil || f.OriginalFinish != "" || f.MissingUsage != 0 || e.HasCredit || !cancelBeforeDispatch && w.Code != 400 {
			t.Fatalf("rejection: %d %+v", w.Code, f)
		}
		if e.ModelEff != "" || e.Realm != "" || e.Account != "" && e.Account != "-" || len(e.Fidelity.Changes) != 0 ||
			cancelBeforeDispatch && (e.Status != 499 || e.Fidelity.ReturnedFinish != "") {
			t.Errorf("unsent candidate recorded: %+v", e)
		}
		g5Ledger(t, h, e, "test", 0, 0, 0)
	}
}

func TestG5CancelledAdapter(t *testing.T) {
	for path, body := range map[string]string{
		"/v1/responses": `{"model":"glm-5.2","stream":true,"store":true,"input":"hi"}`,
		"/v1/messages":  messagesBodyWithTools(msgClient),
	} {
		h, sent := fidelityHandler(t, false, sseOK)
		e := e6Record(t, h)
		ctx, cancel := context.WithCancel(t.Context())
		h.cfg.Upstream.BeforeDispatch = func(context.Context, string) time.Duration { cancel(); return 0 }
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequestWithContext(ctx, "POST", path, strings.NewReader(body)))
		cancel()
		if f := e.Fidelity; len(*sent) != 0 || f.UpstreamCalls != 0 || e.Status != 499 || f.ReturnedFinish != "" || f.VisibleTokens != nil || w.Body.Len() != 0 || len(h.respStore.byID) != 0 {
			t.Errorf("%s: cancelled event=%+v fidelity=%+v body=%s", path, e, f, w.Body)
		}
	}
}

func TestG5Fallback(t *testing.T) {
	for _, abort := range []bool{true, false} {
		up, sent := fakeContinueUpstream(t, func(call int) (int, string) {
			if call == 1 {
				return 429, rateLimit6004Body
			}
			return 200, okChatSSECredit
		})
		h := newFallbackHandler(map[string]string{"glm-5.2": "other"}, up)
		h.cfg.Usage = usage.New("")
		e := e6Record(t, h)
		ctx, cancel := context.WithCancel(t.Context())
		up.BeforeDispatch = func(context.Context, string) time.Duration {
			if abort && len(*sent) != 0 {
				cancel()
			}
			return 0
		}
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(ctx, "POST", g5Chat, strings.NewReader(testContinueBody)))
		cancel()
		f := e.Fidelity
		if abort {
			g5Ledger(t, h, e, "u1", 1, 0, 0)
			if len(*sent) != 1 || e.ModelEff != "" || f.TransportRetries != 0 || slices.Contains(f.Changes, "model_fallback") {
				t.Errorf("unsent retry: sent=%d event=%+v fidelity=%+v", len(*sent), e, f)
			}
		} else {
			g5Ledger(t, h, e, "u1", 2, 105, .42)
			if len(*sent) != 2 || sentModel(t, (*sent)[1]) != "other" || e.ModelEff != "other" || f.TransportRetries != 1 || f.MissingUsage != 0 || !slices.Contains(f.Changes, "model_fallback") {
				t.Errorf("retry: sent=%d event=%+v fidelity=%+v", len(*sent), e, f)
			}
		}
	}
}

func TestG5ErrorUsage(t *testing.T) {
	for _, tc := range []struct {
		status       int
		body, finish string
	}{
		{429, "{\n" + `"code":6004,"usage":{"total_tokens":13,"credit":0.25}}`, ""},
		{502, `data: {"error":{"message":"failed"},"usage":{"total_tokens":13,"credit":0.25}}` + "\n\n", ""},
		{502, `{"choices":false,"usage":{"prompt_tokens":10.0,"completion_tokens":3,"credit":0.25}}`, ""},
		{200, `data: {"choices":[{"delta":{"content":"partial"},"finish_reason":"abort"}],"usage":{"total_tokens":13,"credit":0.25}}` + "\n\ndata: [DONE]\n\n", "abort"},
		{200, `data: {"choices":[{"delta":{"content":"partial"}}],"usage":{"total_tokens":13,"credit":0.25}}` + "\n\n", ""},
	} {
		up, sent := fakeContinueUpstream(t, func(int) (int, string) { return tc.status, tc.body })
		h := newFallbackHandler(map[string]string{"glm-5.2": "other"}, up)
		h.cfg.Usage = usage.New("")
		e := e6Record(t, h)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", g5Chat, strings.NewReader(testContinueBody)))
		f := e.Fidelity
		if len(*sent) != 1 || e.OK || f.OriginalFinish != tc.finish || f.MissingUsage != 0 || f.BilledTokens == nil || *f.BilledTokens != 13 ||
			h.cfg.Usage.Snapshot(0, nil).Totals.Errors != 1 || tc.status >= 400 && (f.VisibleTokens != nil || f.ReturnedFinish != "error") {
			t.Errorf("upstream=%d finish=%q requests=%d ok=%v fidelity=%+v totals=%+v", tc.status, tc.finish, len(*sent), e.OK, f, h.cfg.Usage.Snapshot(0, nil).Totals)
			continue
		}
		g5Ledger(t, h, e, "u1", 1, 13, .25)
	}
}

func TestG5MissingErrorUsage(t *testing.T) {
	const rate = `data: {"error":{"code":6004}}` + "\n\n"
	for _, tc := range []struct {
		status  int
		body    string
		missing int
	}{
		{429, `{"code":6004}`, 0},
		{429, `{"code":6004,"content":"partial"}`, 1},
		{429, `{"error":{"code":6004,"output_tokens":3}}`, 1},
		{200, `data: {"error":{"code":6004,"output_tokens":3}}` + "\n\n", 1},
		{200, `data: {"choices":[{"delta":{"refusal":"no"}}]}` + "\n\n" + rate, 1},
	} {
		up, sent := fakeContinueUpstream(t, func(int) (int, string) { return tc.status, tc.body })
		h := newFallbackHandler(nil, up)
		e := e6Record(t, h)
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", g5Chat, strings.NewReader(testContinueBody)))
		if f := e.Fidelity; len(*sent) != 1 || e.OK || f.MissingUsage != tc.missing || f.BilledTokens != nil {
			t.Errorf("%d %s: calls=%d fidelity=%+v", tc.status, tc.body, len(*sent), f)
		}
	}
}

func TestG5LargeFrame(t *testing.T) {
	// 上游可能把整段正文、终态与账单放在同一帧。
	text := strings.Repeat("x", 1<<20) + `\"usage\":{\"credit\":99}\\`
	body := `data: {"choices":[{"delta":{"content":"` + text + `"},"finish_reason":"stop"}],"usage":{"total_tokens":13,"credit":0.25}}` + "\n\ndata: [DONE]\n\n"
	h, sent := fidelityHandler(t, false, body)
	h.cfg.Usage = usage.New("")
	e := e6Record(t, h)
	wire := fidelityPost(t, h, g5Chat, testContinueBody)
	if f := e.Fidelity; !strings.Contains(wire, text) || len(*sent) != 1 || !e.OK || f.OriginalFinish != "stop" ||
		f.VisibleTokens == nil || *f.VisibleTokens != 13 || f.BilledTokens == nil || *f.BilledTokens != 13 {
		t.Fatalf("large frame: %+v", f)
	}
	g5Ledger(t, h, e, "test", 1, 13, .25)
}

func TestG5CacheAndPartialCredit(t *testing.T) {
	cached := strings.Replace(okChatSSECredit, `"prompt_cache_hit_tokens":90,"prompt_cache_miss_tokens":10`, `"prompt_cache_hit_tokens":0,"prompt_tokens_details":{"cached_tokens":90}`, 1)
	partial := `data: {"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":4,"credit":0.25}}` + "\n\ndata: [DONE]\n\n"
	h, sent := fidelityHandler(t, false, partial, cached)
	h.cfg.Usage = usage.New("")
	e := e6Record(t, h)
	fidelityPost(t, h, g5Chat, testContinueBody)
	g5Ledger(t, h, e, "test", 1, 0, .25)
	if s, _ := h.cfg.Pool.Status("test"); len(s.ModelCosts) != 0 || e.Fidelity.MissingUsage != 1 || e.Fidelity.BilledTokens != nil {
		t.Fatalf("partial: costs=%+v fidelity=%+v", s.ModelCosts, e.Fidelity)
	}
	fidelityPost(t, h, g5Chat, testContinueBody)
	u := h.cfg.Usage.SnapshotWindow(usage.Window{}, nil, nil)
	if len(*sent) != 2 || e.CacheHitTokens != 90 || e.CacheMissTokens != 10 || u.Totals.CacheHitTok != 90 || u.Totals.CacheMissTok != 10 ||
		u.Totals.CreditTokens != 105 || math.Abs(u.Totals.Credits-.67) > 1e-12 || math.Abs(u.Totals.CreditsPer1MTokens-4000) > 1e-9 ||
		len(u.CreditByModel) != 1 || math.Abs(u.CreditByModel[0].CreditsPer1MTokens-4000) > 1e-9 {
		t.Fatalf("totals=%+v model=%+v event=%+v", u.Totals, u.CreditByModel, e)
	}
}

func TestG5AdapterFailure(t *testing.T) {
	for _, trace := range []bool{true, false} {
		h, sent := fidelityHandler(t, false, sseReasoningOnly)
		var e *reqlog.Event
		if trace {
			e = e6Record(t, h)
		}
		before := MetricsSnapshotOf()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"model":"glm-5.2","input":"hi"}`)))
		after := MetricsSnapshotOf()
		if e != nil && (e.OK || e.Status != w.Code || e.Fidelity.ReturnedFinish != "failed" || e.Fidelity.VisibleTokens != nil) {
			t.Errorf("event=%+v fidelity=%+v", e, e.Fidelity)
		}
		if w.Code != 502 || len(*sent) != 1 || after.Total.Failed-before.Total.Failed != 1 || after.fidelity.calls-before.fidelity.calls != 1 || after.fidelity.billed-before.fidelity.billed != 210 || after.fidelity.visibleN != before.fidelity.visibleN {
			t.Errorf("trace=%t status=%d failed=%d billing=%d", trace, w.Code, after.Total.Failed-before.Total.Failed, after.fidelity.billed-before.fidelity.billed)
		}
	}
}

func TestG5LateError(t *testing.T) {
	for _, stream := range []bool{false, true} {
		frames := "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\ndata: {\"error\":{\"message\":\"failed\"}}\n\ndata: [DONE]\n\n"
		h, sent := fidelityHandler(t, false, frames)
		e := e6Record(t, h)
		before := MetricsSnapshotOf().Total.Failed
		wire := fidelityPost(t, h, g5Chat, fmt.Sprintf(`{"stream":%t,%s`, stream, testContinueBody[1:]))
		want := "length"
		if stream {
			want = "error"
		}
		if f := e.Fidelity; len(*sent) != 1 || e.OK || MetricsSnapshotOf().Total.Failed != before+1 ||
			f.OriginalFinish != "" || f.ReturnedFinish != want || f.MissingUsage != 1 || !strings.Contains(wire, `"`+want+`"`) {
			t.Errorf("stream=%v event=%+v fidelity=%+v wire=%s", stream, e, f, wire)
		}
	}
}

func TestG5Undelivered(t *testing.T) {
	for _, mode := range []string{"sync", "stream", "pseudo"} {
		h, _ := fidelityHandler(t, false, okChatSSECredit)
		h.cfg.PseudoStream, h.cfg.Usage = mode == "pseudo", usage.New("")
		e := e6Record(t, h)
		w := &e9Disconnect{ResponseWriter: httptest.NewRecorder(), terminal: `"finish_reason":"stop"`}
		h.ServeHTTP(w, httptest.NewRequest("POST", g5Chat, strings.NewReader(fmt.Sprintf(`{"stream":%t,%s`, mode != "sync", testContinueBody[1:]))))
		if f := e.Fidelity; !w.failed || e.OK || f.OriginalFinish != "stop" || f.ReturnedFinish != "" || f.VisibleTokens != nil || f.BilledTokens == nil || *f.BilledTokens != 105 {
			t.Errorf("%s: failed=%v event=%+v fidelity=%+v", mode, w.failed, e, f)
		}
		g5Ledger(t, h, e, "test", 1, 105, .42)
	}
}

func TestG5ChatFlushError(t *testing.T) {
	for _, pseudo := range []bool{true, false} {
		h, sent := fidelityHandler(t, false, okChatSSECredit)
		h.cfg.PseudoStream, h.cfg.Usage = pseudo, usage.New("")
		e := e6Record(t, h)
		w := &e9FlushFailure{ResponseRecorder: httptest.NewRecorder(), terminal: "data: [DONE]"}
		h.ServeHTTP(w, httptest.NewRequest("POST", g5Chat, strings.NewReader(`{"stream":true,`+testContinueBody[1:])))
		if f := e.Fidelity; !w.failed || e.Status != 499 || len(*sent) != 1 || f.ReturnedFinish != "" || f.VisibleTokens != nil || f.OriginalFinish != "stop" {
			t.Fatalf("pseudo=%t event=%+v fidelity=%+v", pseudo, e, f)
		}
		g5Ledger(t, h, e, "test", 1, 105, .42)
	}
}

func TestG5UnchangedPrompt(t *testing.T) {
	h, sent := fidelityHandler(t, false, sseOK)
	h.cfg.Policy, h.cfg.PromptMode, h.cfg.PromptText = livecfg.Prompt, "custom", "same"
	e := e6Record(t, h)
	fidelityPost(t, h, g5Chat, `{"model":"glm-5.2", "messages":[{"role":"system","content":"same"},{"role":"user","content":"hi"}]}`)
	if len(*sent) != 1 || slices.Contains(e.Fidelity.Changes, "prompt") {
		t.Fatalf("no-op rewrite: %+v", e.Fidelity)
	}
}

func TestG5Changes(t *testing.T) {
	for _, mode := range []string{"sync", "stream", "pseudo"} {
		h, sent := fidelityHandler(t, false, markupUpstreamSSE(markupFixture("", "pwd")))
		h.cfg.Policy, h.cfg.PseudoStream = livecfg.Markup|livecfg.Prompt|livecfg.Budget, mode == "pseudo"
		h.cfg.PromptMode, h.cfg.PromptText = "append", "fixture"
		h.cfg.Upstream.StoreModelMaxOutForTest("cn", map[string]int64{"deepseek-v4.1-flash": 12000})
		e := e6Record(t, h)
		wire := fidelityPost(t, h, g5Chat, fmt.Sprintf(`{"model":"deepseek-v4.1-flash","stream":%t,"messages":[{"role":"user","content":"hi"}],%s}`, mode != "sync", declaredToolsBody))
		f := e.Fidelity
		if len(*sent) != 1 || !strings.Contains((*sent)[0], "fixture") || !strings.Contains(wire, `"finish_reason":"tool_calls"`) ||
			f.OriginalFinish != "stop" || f.ReturnedFinish != "tool_calls" || !slices.Contains(f.Changes, "markup") ||
			!slices.Contains(f.Changes, "prompt") || !slices.Contains(f.Changes, "budget") {
			t.Fatalf("%s: sent=%v wire=%s fidelity=%+v", mode, *sent, wire, f)
		}
	}
}
