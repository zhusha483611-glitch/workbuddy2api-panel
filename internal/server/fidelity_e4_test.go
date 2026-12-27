package server

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestE4Summary(t *testing.T) {
	s := &chatStat{attempts: 8, totalTokens: 91, finishReason: "stop"}
	tr := &requestTrace{start: time.Now(), path: "/v1/responses", stat: s}
	for _, kind := range []string{"failed", "retry_failed", "probe_failed"} {
		s.observeCall(kind, time.Millisecond, "stop", nil)
	}
	if f := tr.event(502).Fidelity; f.UpstreamCalls != 3 || f.MissingUsage != 0 || f.BilledTokens != nil || f.OriginalFinish != "" {
		t.Fatalf("failed: %+v", f)
	}
	n := int64(0)
	s.observeCall("probe", 500*time.Microsecond, "tool_calls", &n)
	s.noteHostedTool()
	s.observeCall("retry", 500*time.Microsecond, "length", nil)
	s.setVisibleTokens(&n)
	zero := tr.event(200).Fidelity
	n = 11
	s.observeCall("continuation", time.Millisecond, "stop", &n)
	s.noteChange("length")
	s.noteChange("length")
	s.setReturnedFinish("completed")
	s.setVisibleTokens(&n)
	n = 98
	e := tr.event(200)
	f := e.Fidelity
	if zero.BilledTokens == nil || *zero.BilledTokens != 0 || zero.VisibleTokens == nil || *zero.VisibleTokens != 0 {
		t.Fatalf("zero snapshot: %+v", zero)
	}
	if e.Attempts != 8 || e.TotalTokens != 91 || e.FinishReason != "stop" ||
		f.UpstreamCalls != 6 || f.TransportRetries != 2 || f.ProbeCalls != 2 || f.HostedToolCalls != 1 ||
		f.SemanticRetries != 1 || f.UpstreamMs != 5 || f.OriginalFinish != "length" || f.ReturnedFinish != "completed" ||
		f.MissingUsage != 1 || *f.VisibleTokens != 11 || *f.BilledTokens != 11 || strings.Join(f.Changes, ",") != "length" {
		t.Fatalf("event=%+v summary=%+v", e, f)
	}
	s.setVisibleTokens(nil)
	if tr.event(200).Fidelity.VisibleTokens != nil {
		t.Fatal("visible should be unknown")
	}
}

func TestE4Concurrent(t *testing.T) {
	s := &chatStat{}
	var wg sync.WaitGroup
	for range 64 {
		wg.Go(func() {
			s.observeCall("probe", time.Millisecond, "tool_calls", new(int64(2)))
			s.noteHostedTool()
			s.noteChange("hosted_search")
			s.setReturnedFinish("stop")
			s.setVisibleTokens(new(int64(0)))
			_ = s.fidelity()
		})
	}
	wg.Wait()
	f := s.fidelity()
	if f.UpstreamCalls != 64 || f.ProbeCalls != 64 || f.HostedToolCalls != 64 || f.UpstreamMs != 64 || *f.BilledTokens != 128 || len(f.Changes) != 1 {
		t.Fatalf("summary=%+v", f)
	}
}

func TestE4MetricsWithoutTrace(t *testing.T) {
	s := &chatStat{model: "e4", uid: "secret"}
	s.observeCall("first", time.Millisecond, "secret", new(int64(7)))
	s.observeCall("probe", time.Millisecond, "", nil)
	s.noteChange("secret")
	s.setReturnedFinish("secret")
	s.setVisibleTokens(new(int64(0)))
	before := MetricsSnapshotOf().fidelity
	t.Cleanup(func() {
		promMetrics.mu.Lock()
		defer promMetrics.mu.Unlock()
		delete(promMetrics.by, s.model)
		promMetrics.fidelity = before
	})
	noteProm(s, time.Second)
	after := MetricsSnapshotOf().fidelity
	if after.calls-before.calls != 2 || after.billed-before.billed != 7 || after.visible != before.visible || after.visibleN-before.visibleN != 1 || after.billedN-before.billedN != 1 || after.missing-before.missing != 1 {
		t.Fatalf("before=%+v after=%+v", before, after)
	}
	var snap MetricsSnapshot
	snap.fidelity.add(s)
	text := writePromMetrics(snap, nil, 0, 0, false)
	raw, err := json.Marshal(s.fidelity())
	if err != nil || strings.Contains(text+string(raw), "secret") ||
		!strings.Contains(text, `wb2api_upstream_calls_total{kind="first"} 1`) ||
		!strings.Contains(text, `wb2api_upstream_calls_total{kind="probe"} 1`) ||
		!strings.Contains(text, `wb2api_usage_observations_total{scope="visible"} 1`) {
		t.Fatalf("summary=%s metrics=%s", raw, text)
	}
}

func TestE4Entry(t *testing.T) {
	for _, path := range []string{"/v1/chat/completions", "/v1/messages", "/messages", "/v1/responses", "/v1/search", "/v1/images/generations"} {
		tr := &requestTrace{start: time.Now(), path: path}
		e := tr.event(401)
		if path == "/v1/search" || path == "/v1/images/generations" {
			tr.stat = &chatStat{}
			if e.Fidelity != nil || tr.event(200).Fidelity != nil {
				t.Errorf("%s: not chat", path)
			}
		} else if e.Fidelity == nil || e.Fidelity.UpstreamCalls != 0 || e.Fidelity.BilledTokens != nil || e.Fidelity.VisibleTokens != nil || e.Fidelity.MissingUsage != 0 {
			t.Errorf("%s: rejected before dispatch: %+v", path, e.Fidelity)
		}
	}
}
