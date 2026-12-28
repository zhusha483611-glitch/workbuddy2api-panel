package server

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
	"github.com/misakano7545/workbuddy2api-panel/internal/ratelimit"
	"github.com/misakano7545/workbuddy2api-panel/internal/upstream"
)

func TestFidelityInputGate(t *testing.T) {
	const common = `{"model":"deepseek-v4.1-flash","temperature":0,"top_p":0.7,`
	const chat = `"max_tokens":128,"messages":[{"role":"system","content":"rule"},{"role":"user","content":"one"},{"role":"assistant","content":"ok","tool_calls":[{"id":"c","type":"function","function":{"name":"read","arguments":"{}"}}]},{"role":"tool","tool_call_id":"c","content":"external"},{"role":"user","content":"two"}]}`
	const resp = `"max_output_tokens":128,"instructions":"rule","input":[{"role":"user","content":"one"},{"role":"assistant","content":"ok"},{"type":"function_call","call_id":"c","name":"read","arguments":"{}"},{"type":"function_call_output","call_id":"c","output":"external"},{"role":"user","content":"two"}]}`
	const msg = `"max_tokens":128,"system":"rule","messages":[{"role":"user","content":"one"},{"role":"assistant","content":[{"type":"text","text":"ok"},{"type":"tool_use","id":"c","name":"read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"c","content":"external"},{"type":"text","text":"two"}]}]}`
	for path, suffix := range map[string]string{"/v1/chat/completions": chat, "/v1/responses": resp, "/v1/messages": msg} {
		t.Run(path, func(t *testing.T) {
			h, reqs := fidelityHandler(t, false, testSeg2Text)
			h.cfg.Upstream.KeepRecentRounds.Store(1)
			upstream.ResetPrepareBodyParseCount()
			fidelityPost(t, h, path, common+suffix)
			if len(*reqs) != 1 || upstream.PrepareBodyParseCount() != 1 {
				t.Fatalf("outbound=%d parses=%d", len(*reqs), upstream.PrepareBodyParseCount())
			}
			wire := reqBody(t, (*reqs)[0])
			msgs := wire["messages"].([]any)
			if replayRoles(msgs) != "system,user,assistant,tool,user" || wire["max_tokens"] != float64(128) || wire["temperature"] != float64(0) || wire["top_p"] != 0.7 || wire["thinking"] != nil || wire["reasoning_effort"] != nil {
				t.Fatal(wire)
			}
			for i, text := range []string{"rule", "one", "ok", "external", "two"} {
				m := msgs[i].(map[string]any)
				if m["content"] != text || (m["startsNewUserRequest"] == true) != (i == 4) || m["reasoning"] != nil || m["reasoning_content"] != nil {
					t.Error(m)
				}
			}
			call := msgs[2].(map[string]any)["tool_calls"].([]any)[0].(map[string]any)
			fn := call["function"].(map[string]any)
			if call["id"] != "c" || fn["name"] != "read" || fn["arguments"] != "{}" || msgs[3].(map[string]any)["tool_call_id"] != "c" || wire["extra_vars"].(map[string]any)["initiator"] != "user" {
				t.Fatal(wire)
			}
		})
	}
}

func TestFidelityInputReject(t *testing.T) {
	for _, p := range []livecfg.Policy{0, livecfg.History} {
		for _, in := range []string{
			`{"role":"tool","tool_call_id":"missing","content":"external"}`,
			`{"role":"assistant","content":[{"type":"reasoning_text","text":"secret"}]}`,
			`{"role":"assistant","tool_calls":[{"id":"c","function":{"name":"x","arguments":"{}"}}]},{"role":"tool","tool_call_id":"c","content":[{"type":"image_url","image_url":"img:1"}]}`,
		} {
			h, reqs := fidelityHandler(t, false, testSeg2Text)
			h.cfg.Policy = p
			h.cfg.Upstream.KeepRecentRounds.Store(1)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"},`+in+`,{"role":"user","content":"next"}]}`)))
			if len(*reqs) != 0 || w.Code != 400 || !strings.Contains(w.Body.String(), "invalid_request") || strings.Contains(w.Body.String(), "secret") {
				t.Errorf("policy=%d calls=%d status=%d %s", p, len(*reqs), w.Code, w.Body)
			}
			st, _ := h.cfg.Pool.Status("test")
			if st.InFlight != 0 || st.ErrTotal != 0 || st.ConsecutiveFails != 0 || st.Cooling {
				t.Fatal(st)
			}
		}
	}
}

func TestFidelityContextRefusal(t *testing.T) {
	h, _ := fidelityHandler(t, false)
	up, reqs := fakeContinueUpstream(t, func(int) (int, string) {
		return 400, `{"code":11115,"msg":"prompt is too long: 300000 tokens > 200000 maximum"}`
	})
	h.cfg.Upstream = up
	up.KeepRecentRounds.Store(1)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"first"},{"role":"assistant","content":"second"},{"role":"user","content":"third"}]}`)))
	if w.Code != 400 || !strings.Contains(w.Body.String(), "prompt_too_long") || !strings.Contains(w.Body.String(), "300000") || len(*reqs) != 1 || len(reqBody(t, (*reqs)[0])["messages"].([]any)) != 3 {
		t.Fatalf("status=%d requests=%v body=%s", w.Code, *reqs, w.Body)
	}
}

func TestFidelityHostedRoute(t *testing.T) {
	const body = `{"model":"model-a","input":"question","tools":[{"type":"web_search"}]}`
	t.Run("hold after degrade", func(t *testing.T) {
		h, _ := newModelLimitHandler(t, ratelimit.Policy{Overrides: []ratelimit.ModelLimit{
			manLimit("cn", "model-a", 1, ratelimit.OnHitDegrade, "model-b"),
			manLimit("cn", "model-b", 1, ratelimit.OnHitHold),
		}})
		f := &searchToolFake{}
		h.cfg.Upstream = f.client()
		h.cfg.Policy = livecfg.HostedSearch
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(body)))
		if w.Code != 429 || f.chatCalls != 0 || len(f.searchQ) != 0 {
			t.Fatalf("code=%d chats=%d searches=%d", w.Code, f.chatCalls, len(f.searchQ))
		}
	})
	t.Run("global preference", func(t *testing.T) {
		f := &routeFake{cnCatalog: `{"code":0,"data":{"models":[{"id":"model-a","supportsToolCall":true}]}}`, globalEnabled: true}
		h := routeTestHandler(t, f, nil, nil, true)
		h.cfg.Live.Store(livecfg.Snapshot{BareRealm: "global"})
		h.cfg.Policy = livecfg.HostedSearch
		if h.bareRealmRoute("model-a") != "global" {
			t.Fatal("global fixture missing")
		}
		f.reset()
		fidelityPost(t, h, "/v1/responses", body)
		if len(f.hosts) == 0 {
			t.Fatal("missing probe")
		}
		for _, host := range f.hosts {
			if host != "gl.example" {
				t.Fatalf("wrong realm: %v", f.hosts)
			}
		}
	})
	for _, tool := range []string{"web_search", "image_generation"} {
		t.Run(tool, func(t *testing.T) {
			search := &searchToolFake{}
			image := &imageToolFake{imgFail: true}
			h, bodies := newSearchToolHandler(search), &search.chatBodies
			if tool == "image_generation" {
				h, bodies = newImageToolHandler(image), &image.chatBodies
			}
			h.cfg.Policy = livecfg.HostedSearch | livecfg.HostedImage | livecfg.History
			h.cfg.Upstream.KeepRecentRounds.Store(1)
			fidelityPost(t, h, "/v1/responses", strings.Replace(body, "web_search", tool, 1))
			if len(*bodies) < 2 {
				t.Fatal("missing final request")
			}
			msgs := reqBody(t, (*bodies)[len(*bodies)-1])["messages"].([]any)
			if len(msgs) < 2 || msgs[0].(map[string]any)["content"] != "question" || msgs[0].(map[string]any)["startsNewUserRequest"] != true || msgs[len(msgs)-1].(map[string]any)["startsNewUserRequest"] == true {
				t.Fatal(msgs)
			}
		})
	}
}

func TestFidelityBeforeHosted(t *testing.T) {
	for _, tc := range []struct{ name, path, body string }{
		{"search", "/v1/responses", `"input":"hi","store":true,"tools":[{"type":"web_search"}]}`},
		{"image", "/v1/responses", `"input":"hi","store":true,"tools":[{"type":"image_generation"}]}`},
		{"messages", "/v1/messages", `"messages":[{"role":"user","content":"hi"}],"tools":[{"type":"web_search_20250305","name":"web_search"}]}`},
	} {
		for name, status := range map[string]int{"shape": 413, "credits": 429, "cap": 400, "privacy": 400, "hidden": 400, "alias conflict": 400, "effort": 400} {
			t.Run(tc.name+"/"+name, func(t *testing.T) {
				h, reqs := fidelityHandler(t, false, testSeg2Text, testSeg2Text)
				h.cfg.Policy = livecfg.HostedImage | livecfg.HostedSearch
				body := `{"model":"m","max_tokens":100,` + tc.body
				switch name {
				case "shape":
					h.cfg.Shape.MaxBytes = 1
				case "credits":
					h.SetBudgetLimit(1)
					h.budget.add(5, true)
				case "alias conflict":
					body = strings.Replace(body, `"max_tokens":100`, `"max_tokens":100,"max_output_tokens":99`, 1)
				case "effort":
					effort := `"reasoning":{"effort":"medium"}`
					if tc.name == "messages" {
						effort = `"output_config":{"effort":"medium"}`
					}
					body = strings.Replace(body, `"model":"m"`, `"model":"deepseek-v4.1-flash",`+effort, 1)
				case "cap":
					h.cfg.Upstream.StoreModelMaxOutForTest("cn", map[string]int64{"m": 50})
				case "privacy":
					body = strings.Replace(body, `"hi"`, `"cc_entrypoint=secret;"`, 1)
				case "hidden":
					h.cfg.Live.Store(livecfg.Snapshot{HiddenModels: map[string]struct{}{"cn:m": {}}})
				}
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest("POST", tc.path, strings.NewReader(body)))
				if len(*reqs) != 0 || w.Code != status || !strings.Contains(w.Body.String(), `"error"`) || strings.Contains(w.Body.String(), "secret") || len(h.respStore.byID) != 0 {
					t.Errorf("calls=%d status=%d records=%d %s", len(*reqs), w.Code, len(h.respStore.byID), w.Body)
				}
			})
		}
	}
}
