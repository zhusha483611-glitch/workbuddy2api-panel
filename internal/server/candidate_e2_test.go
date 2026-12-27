package server

import (
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/auth"
	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
	"github.com/misakano7545/workbuddy2api-panel/internal/upstream"
)

func TestE2Candidate(t *testing.T) {
	f := &routeFake{cnCatalog: `{"code":0,"data":{"models":[{"id":"b","supportsToolCall":false,"supportsReasoning":false},{"id":"unknown"}]}}`}
	h := routeTestHandler(t, f, nil, []string{"alias=global:b"}, true)
	h.cfg.ModelFallback = func() map[string]string { return map[string]string{"a": "b"} }
	if _, err := h.cfg.Upstream.FetchModels(&auth.Auth{UID: "c1", AccessToken: "at", Domain: "www.codebuddy.cn"}); err != nil {
		t.Fatal(err)
	}
	f.cnCatalog = `{"code":0,"data":{"models":[{"id":"b","supportsToolCall":true,"supportsImages":true,"supportsReasoning":true,"reasoning":{"supportedEfforts":["high"],"canDisableThinking":true,"summary":"auto"},"maxInputTokens":10000,"maxOutputTokens":512}]}}`
	if _, err := h.cfg.Upstream.FetchModels(&auth.Auth{UID: "g1", AccessToken: "at", Domain: "www.workbuddy.ai"}); err != nil {
		t.Fatal(err)
	}
	f.reset()
	const tools = `"tools":[{"type":"function","function":{"name":"f"}}]`
	body := []byte(`{"model":"a",` + tools + `}`)
	target := h.cfg.ModelFallback()["a"]
	if mi, ok := h.cfg.Upstream.ModelCapabilities("cn", target); !ok || !mi.SupportsToolCallSet || mi.SupportsToolCall || h.candidateAllowed("cn", target, body, false) {
		t.Fatal("6004 fallback must exclude cn:b", mi)
	}
	alias, _ := h.modelAlias("cn", "alias")
	realm, bare := resolveModel(alias)
	for _, tc := range []struct {
		field string
		want  bool
	}{
		{`"tools":[{"type":"function","function":{"name":"f","strict":true}}]`, false},
		{`"thinking":{"type":"enabled","budget_tokens":256}`, false},
		{tools, true}, {`"messages":[{"role":"user","content":[{"type":"image\u005furl"}]}]`, true},
		{tools + `,"parallel_tool_calls":true`, false}, {tools + `,"parallel_tool_calls":false`, false},
		{`"response_format":{"type":"json_schema"}`, false}, {`"response_format":{"type":"json_object"}`, false},
		{`"reasoning_effort":"high"`, true}, {`"reasoningEffort":"low"`, false}, {`"reasoning":{"effort":"low"}`, false},
		{`"thinking":{"type":"enabled"}`, true}, {`"thinking":{"type":"disabled"}`, true}, {`"reasoning_summary":"auto"`, true}, {`"reasoning_summary":"detailed"`, false},
		{`"max_tokens":512`, true}, {`"max_completion_tokens":513`, false}, {`"max_output_tokens":513`, false}, {`"context_length":10000`, true}, {`"context_window":10001`, false},
	} {
		req := []byte(`{` + tc.field + `}`)
		if got := h.candidateAllowed(realm, bare, req, false); got != tc.want {
			t.Errorf("%s got %v", tc.field, got)
		}
		for _, id := range []string{"b", "unknown", "missing"} {
			if h.candidateAllowed("cn", id, req, false) {
				t.Errorf("allowed cn:%s %s", id, req)
			}
		}
	}
	if h.candidateAllowed("global", "b-v2", body, false) || h.candidateAllowed("cn", "b", []byte(`{}`), true) || !h.candidateAllowed("global", "b", []byte(`{}`), true) {
		t.Fatal("version or hosted")
	}
	for _, plain := range []string{`{"messages":[{"role":"user","content":"hi"}]}`, `{` + tools + `,"tool_choice":{"type":"none"}}`, `{"response_format":{"type":"text"}}`} {
		if !h.candidateAllowed("cn", "missing", []byte(plain), false) {
			t.Error(plain)
		}
	}
	if len(f.hosts) != 0 {
		t.Fatal(f.hosts)
	}
}

func TestE2Catalog(t *testing.T) {
	resetDynamicModelsCache()
	t.Cleanup(resetDynamicModelsCache)
	f := &routeFake{cnCatalog: `{"code":0,"data":{"models":[
 {"id":"glm-5.2","supportsToolCall":false,"supportsImages":false,"supportsReasoning":false,"reasoning":{"supportedEfforts":["high"],"canDisableThinking":true}},
 {"id":"b","maxInputTokens":10000,"maxOutputTokens":512,"reasoning":{"supportedEfforts":["low","high"],"defaultEffort":"low"}},
 {"id":"glm-5.3","maxInputTokens":9000,"maxOutputTokens":600,"supportsReasoning":true,"reasoning":{"defaultEffort":"medium"}},
 {"id":"c","maxInputTokens":9000,"maxOutputTokens":600,"reasoning":{"supportedEfforts":["medium"]}}
 ]}}`}
	h := routeTestHandler(t, f, []livecfg.ModelRoute{{Match: "alias", Target: "cn:glm-5.2", OverrideCatalog: true}}, nil, false)
	h.cfg.Upstream.SetEffortPolicy(&upstream.EffortPolicy{Enabled: true, DefaultEffort: "high"})
	entries := h.modelList()
	if len(entries) != 5 {
		t.Fatal(entries)
	}
	for _, e := range entries {
		m := codexCatalog([]map[string]any{e}, "0.162.1")[0]
		switch e["id"] {
		case "cn:glm-5.2", "alias":
			for _, key := range []string{"supports_tool_call", "supports_images", "supports_reasoning", "tool_call", "reasoning"} {
				if e[key] != false {
					t.Errorf("missing explicit false %s: %v", key, e)
				}
			}
			for _, key := range []string{"context_length", "max_output_tokens", "limit", "reasoning_supported_efforts", "reasoning_default_effort", "reasoning_options", "supported_reasoning_levels"} {
				if _, ok := e[key]; ok {
					t.Errorf("invented %s", key)
				}
			}
			if len(codexEfforts(t, m)) != 0 || m["context_window"] != nil {
				t.Error(m)
			}
		case "cn:b":
			if e["supports_tool_call"] != nil || e["reasoning_default_effort"] != "low" || m["default_reasoning_level"] != "low" || m["context_window"] != int64(10000) {
				t.Error(e, m)
			}
		case "cn:glm-5.3":
			if lv := codexEfforts(t, m); len(lv) != 1 || lv[0] != "medium" || m["default_reasoning_level"] != "medium" {
				t.Error(m)
			}
		case "cn:c":
			if m["default_reasoning_level"] != nil || len(codexEfforts(t, m)) != 1 {
				t.Error(m)
			}
		default:
			t.Fatal(e)
		}
	}
}
