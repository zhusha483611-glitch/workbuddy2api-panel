package server

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/misakano7545/workbuddy2api-panel/internal/reqlog"
	"github.com/misakano7545/workbuddy2api-panel/internal/upstream"
)

func e6Record(t *testing.T, h *Handler) *reqlog.Event {
	t.Helper()
	h.cfg.RequestLog = reqlog.New(reqlog.Config{})
	t.Cleanup(h.cfg.RequestLog.Close)
	var event reqlog.Event
	h.cfg.RequestLog.SetObserver(func(e reqlog.Event) { event = e })
	return &event
}

func TestE6Segments(t *testing.T) {
	stream := `{"stream":true,` + testContinueBody[1:]
	multi := `data: {"usage":{"prompt_tokens":20,"completion_tokens":3,"total_tokens":23}}` + "\n\n" + testSeg2Text
	const rescue = `{"model":"deepseek-v4.1-flash","max_tokens":1024,"reasoning_effort":"high","messages":[{"role":"user","content":"hi"}]}`
	for _, tc := range []struct {
		name, body, first, second, change, finish string
		billed                                    int64
	}{
		{"sync", testContinueBody, testSeg2Text, "", "", "stop", 27},
		{"multi-usage", stream, multi, "", "", "stop", 30},
		{"stream", stream, testSeg1Text, testSeg2Text, "length", "length", 42},
		{"pseudo", stream, testSeg1Text, testSeg2Text, "length", "length", 42},
		{"discarded", `{"stream":true,` + toolLoopBody[1:], segToolOnlyStop, segToolOnlyText, "toolonly", "stop", 106542 + 106618},
		{"sync-rescue", rescue, segStarvedAllThinking, testSeg2Text, "starved", "length", 8202 + 27},
		{"stream-rescue", `{"stream":true,` + rescue[1:], segStarvedAllThinking, testSeg2Text, "starved", "length", 8202 + 27},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, sent := scriptedChatHandler(t, tc.first, tc.second)
			h.cfg.PseudoStream = tc.name == "pseudo"
			e := e6Record(t, h)
			wire := fidelityPost(t, h, "/v1/chat/completions", tc.body)
			want := 1
			if tc.second != "" {
				want++
			}
			f := e.Fidelity
			if len(*sent) != want || e.Attempts != 1 || f == nil || f.UpstreamCalls != want ||
				f.SemanticRetries != want-1 || f.TransportRetries != 0 || f.ProbeCalls != 0 || f.MissingUsage != 0 ||
				f.OriginalFinish != tc.finish || (tc.change != "" && !slices.Contains(f.Changes, tc.change)) || strings.Contains(wire, "无关紧要的说明") {
				t.Fatalf("sent=%d attempts=%d fidelity=%+v", len(*sent), e.Attempts, f)
			}
			if f.BilledTokens == nil {
				t.Fatal("missing segment usage")
			}
			if *f.BilledTokens != tc.billed || e.TotalTokens != tc.billed {
				t.Fatalf("billed=%d ledger=%d want %d", *f.BilledTokens, e.TotalTokens, tc.billed)
			}
		})
	}
}

func TestE6Retry(t *testing.T) {
	shortenAdvisoryResend(t)
	h, _ := scriptedChatHandler(t, sseOK)
	calls := 0
	h.cfg.Upstream = newFakeUpstream(t, func(string) (int, string, bool) {
		calls++
		if calls == 1 {
			return 400, advisoryBody, false
		}
		return 200, testSeg1Text, true
	})
	e := e6Record(t, h)
	fidelityPost(t, h, "/v1/chat/completions", testContinueBody)
	if f := e.Fidelity; calls != 2 || e.Attempts != 2 || f.UpstreamCalls != calls || f.TransportRetries != 1 ||
		f.SemanticRetries != 0 || f.MissingUsage != 0 || f.OriginalFinish != "length" || f.BilledTokens == nil || *f.BilledTokens != 15 {
		t.Fatalf("sent=%d attempts=%d fidelity=%+v", calls, e.Attempts, f)
	}
}

func TestE6Hosted(t *testing.T) {
	probe := strings.Replace(webSearchCallStream(), "data: [DONE]", `data: {"usage":{"total_tokens":11}}`+"\n\ndata: [DONE]", 1)
	for _, tc := range []struct {
		name, body    string
		probes, tools int
	}{
		{"direct", hostedSearchRequest, 1, 0},
		{"answer-from-probe", hostedSearchRequest, 2, 1},
		{"failed-search", strings.Replace(hostedSearchRequest, `"type":"web_search"`, `"type":"web_search","max_uses":1`, 1), 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &searchToolFake{streams: []string{probe, sseOK}, searchFail: tc.name == "failed-search"}
			if tc.tools == 0 {
				fake.streams = []string{sseOK}
			}
			h := newSearchToolHandler(fake)
			e := e6Record(t, h)
			fidelityPost(t, h, "/v1/responses", tc.body)
			f := e.Fidelity
			wantFinish := "stop"
			if len(fake.searchQ) != tc.tools || fake.chatCalls != 1+tc.tools || f.UpstreamCalls != fake.chatCalls ||
				f.ProbeCalls != tc.probes || f.HostedToolCalls != tc.tools || f.TransportRetries != 0 || f.MissingUsage != 0 || f.OriginalFinish != wantFinish ||
				f.BilledTokens == nil || *f.BilledTokens != int64(2+11*tc.tools) || !slices.Contains(f.Changes, "hosted_search") {
				t.Fatalf("chat=%d search=%d fidelity=%+v", fake.chatCalls, len(fake.searchQ), f)
			}
		})
	}
	image := &pipeFake{imgResp: func(int) (int, string, error) { return 200, pipeImageOK, nil }}
	h := image.handler("a")
	e := e6Record(t, h)
	postImageToolReq(t.Context(), h, false)
	if f := e.Fidelity; image.chatCalls.Load() != 2 || image.imgCalls.Load() != 1 || f.UpstreamCalls != 2 ||
		f.ProbeCalls != 1 || f.HostedToolCalls != 1 || f.MissingUsage != 1 || f.BilledTokens == nil || *f.BilledTokens != 2 ||
		!slices.Contains(f.Changes, "hosted_image") {
		t.Fatalf("chat=%d image=%d fidelity=%+v", image.chatCalls.Load(), image.imgCalls.Load(), f)
	}
}

func TestE6HostedNotDispatched(t *testing.T) {
	for _, phase := range []string{"prepare", "tool"} {
		t.Run(phase, func(t *testing.T) {
			fake := &searchToolFake{}
			h := newSearchToolHandler(fake)
			e := e6Record(t, h)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			want := 1
			if phase == "prepare" {
				h.cfg.Shape.MaxBytes = 700
				want = 0
			} else {
				h.cfg.Upstream.BeforeDispatch = func(context.Context, string) time.Duration {
					if fake.chatCalls > 0 {
						cancel()
					}
					return 0
				}
			}
			r := httptest.NewRequestWithContext(ctx, "POST", "/v1/responses", strings.NewReader(hostedSearchRequest))
			h.ServeHTTP(httptest.NewRecorder(), r)
			if f := e.Fidelity; fake.chatCalls != want || f.UpstreamCalls != want || f.ProbeCalls != want || len(fake.searchQ) != 0 ||
				f.HostedToolCalls != 0 || f.BilledTokens != nil || f.MissingUsage != want || f.OriginalFinish != "" {
				t.Fatalf("chats=%d tools=%d fidelity=%+v", fake.chatCalls, len(fake.searchQ), f)
			}
		})
	}
}

func TestE6PendingClose(t *testing.T) {
	started := make(chan struct{})
	up := &upstream.Client{ChatBaseCN: "https://fake.example", HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		close(started)
		<-r.Context().Done()
		return nil, r.Context().Err()
	})}}
	r := newTestContinueReader(t, up, testContinueBody, io.NopCloser(strings.NewReader(testSeg1Text)))
	r.stat = &chatStat{}
	for r.pending == nil && !r.done {
		r.step()
	}
	if r.pending == nil {
		t.Fatal("no continuation")
	}
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("continuation did not start")
	}
	r.Close()
	r.Close()
	if f := r.stat.fidelity(); f.UpstreamCalls != 1 || f.SemanticRetries != 1 || f.BilledTokens != nil || f.MissingUsage != 0 {
		t.Fatalf("cancelled continuation: %+v", f)
	}
}

func TestE6Close(t *testing.T) {
	h, sent := scriptedChatHandler(t, testSeg1Text, `data: {"choices":[{"delta":{"content":"继续"}}]}`+"\n\n")
	e := e6Record(t, h)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w := &failAfterWriter{ResponseRecorder: httptest.NewRecorder(), marker: "继续", cancel: cancel}
	r := httptest.NewRequestWithContext(ctx, "POST", "/v1/chat/completions", strings.NewReader(`{"stream":true,`+testContinueBody[1:]))
	h.ServeHTTP(w, r)
	if f := e.Fidelity; !w.broken || len(*sent) != 2 || f.UpstreamCalls != 2 || f.SemanticRetries != 1 || f.MissingUsage != 1 || f.BilledTokens == nil || *f.BilledTokens != 15 {
		t.Fatalf("disconnected=%t sent=%d fidelity=%+v", w.broken, len(*sent), f)
	}
}
