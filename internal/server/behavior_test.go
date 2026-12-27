package server

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
	"github.com/misakano7545/workbuddy2api-panel/internal/reqlog"
	"github.com/misakano7545/workbuddy2api-panel/internal/upstream"
)

const continuationTestPolicy = livecfg.Length | livecfg.Browser | livecfg.Narration | livecfg.ToolOnly | livecfg.Starved | livecfg.Budget | livecfg.Thinking

func continuationMeta() upstream.ChatMeta {
	return upstream.ChatMeta{Behavior: &upstream.ChatBehavior{Policy: continuationTestPolicy}}
}

func TestBehaviorAtIngress(t *testing.T) {
	rec := reqlog.New(reqlog.Config{})
	defer rec.Close()
	for _, log := range []*reqlog.Recorder{nil, rec} {
		for _, path := range []string{"/v1/chat/completions", "/v1/responses", "/v1/messages", "/messages"} {
			h := NewHandler(Config{RequestLog: log})
			h.mux = http.NewServeMux()
			var got *upstream.ChatBehavior
			h.mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
				got, _ = r.Context().Value(behaviorKey{}).(*upstream.ChatBehavior)
				if (requestTraceFrom(r) != nil) != (log != nil) {
					t.Fatal("trace changed")
				}
			})
			send := func() { h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", path, nil)) }
			send()
			if got == nil || got.Policy != 0 {
				t.Fatalf("%s: non-native zero config", path)
			}
			h.cfg.Policy = livecfg.Narration | livecfg.HostedSearch
			h.cfg.Live = livecfg.New(livecfg.Snapshot{WebSearchOff: true})
			send()
			first := got
			h.cfg.Live.Store(livecfg.Snapshot{NarrationOff: true})
			send()
			if first.Policy != livecfg.Narration || got.Policy != livecfg.HostedSearch {
				t.Fatalf("%s: policy changed mid-request", path)
			}
		}
	}
	if (upstream.ChatMeta{AgentType: upstream.AgentTypeAuxiliary}).Behavior != nil {
		t.Fatal("background call inherited gateway policy")
	}
}
