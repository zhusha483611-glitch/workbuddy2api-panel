package server

import (
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/auth"
	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
	"github.com/misakano7545/workbuddy2api-panel/internal/ratelimit"
	"github.com/misakano7545/workbuddy2api-panel/internal/upstream"
)

// Populate the exact capability snapshot without adding catalog GETs to the chat script.
func e5Catalog(t *testing.T, c *upstream.Client, models string) {
	t.Helper()
	old := c.HTTP
	defer func() { c.HTTP = old }()
	c.HTTP = (&routeFake{cnCatalog: `{"code":0,"data":{"models":[` + models + `]}}`}).client().HTTP
	if _, err := c.FetchModels(&auth.Auth{UID: "c1", AccessToken: "test", Domain: "www.codebuddy.cn"}); err != nil {
		t.Fatal(err)
	}
}

const e5Tools = `"tools":[{"type":"function","function":{"name":"f"}}]`

func e5Chat(h *Handler, model, fields string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	body := `{"model":"` + model + `",` + fields + `,"messages":[{"role":"user","content":"hi"}]}`
	h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body)))
	return w
}

func TestE5Quota(t *testing.T) {
	for _, tc := range []struct{ name, model, target, fields string }{
		{"G4", "a", "b", e5Tools},
		{"unknown", "a", "missing", e5Tools},
		{"named", "cn:a", "c", e5Tools},
		{"realm", "a", "global:c", e5Tools},
		{"parallel", "a", "c", e5Tools + `,"parallel_tool_calls":false`},
		{"reasoning", "a", "b", `"reasoning_effort":"high"`},
		{"format", "a", "c", `"response_format":{"type":"json_object"}`},
		{"special", "deepseek-v4.1-flash", "deepseek-v4-flash", e5Tools},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up, sent := fakeContinueUpstream(t, func(i int) (int, string) {
				if i == 1 {
					return 429, rateLimit6004Body
				}
				return 200, sseOK
			})
			e5Catalog(t, up, `{"id":"b","supportsToolCall":false},{"id":"c","supportsToolCall":true}`)
			_, bare := resolveModel(tc.model)
			h := newFallbackHandler(map[string]string{bare: tc.target}, up)
			e := e6Record(t, h)
			for _, calls := range []int{1, 0} { // live 6004, then no account during cooldown
				w := e5Chat(h, tc.model, tc.fields)
				if w.Code != 429 || !strings.Contains(w.Body.String(), "6004") || len(*sent) != 1 || sentModel(t, (*sent)[0]) != bare || e.Fidelity.UpstreamCalls != calls || e.ModelEff != "" {
					t.Fatalf("status=%d sent=%d eff=%s fidelity=%+v %s", w.Code, len(*sent), e.ModelEff, e.Fidelity, w.Body)
				}
			}
		})
	}
}

func TestE5Mapping(t *testing.T) {
	for _, mode := range []string{"alias", "route"} {
		t.Run(mode, func(t *testing.T) {
			var cfg livecfg.Snapshot
			if mode == "alias" {
				cfg.ModelAliases = livecfg.NormalizeModelAliases([]string{"a=b"})
			} else {
				cfg.ModelRoutes = []livecfg.ModelRoute{{Match: "a", Target: "b", OverrideCatalog: true}}
			}
			h, sent := fidelityHandler(t, false, sseOK, sseOK)
			h.cfg.Live.Store(cfg)
			h.cfg.Policy = livecfg.HostedSearch
			e := e6Record(t, h)
			for _, req := range [][2]string{
				{"/v1/chat/completions", `{"model":"a","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,aGk="}}]}]}`},
				{"/v1/responses", `{"model":"a","input":"hi","tools":[{"type":"web_search"}]}`},
			} {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest("POST", req[0], strings.NewReader(req[1])))
				if w.Code != 400 || len(*sent) != 0 || e.Fidelity.UpstreamCalls != 0 {
					t.Fatalf("status=%d sent=%d %s", w.Code, len(*sent), w.Body)
				}
			}
			if w := e5Chat(h, "cn:a", e5Tools); w.Code != 200 || len(*sent) != 1 || sentModel(t, (*sent)[0]) != "a" {
				t.Fatalf("pinned: %d %v", w.Code, *sent)
			}
			e5Catalog(t, h.cfg.Upstream, `{"id":"b","supportsToolCall":true}`)
			if w := e5Chat(h, "a", e5Tools); w.Code != 200 || len(*sent) != 2 || sentModel(t, (*sent)[1]) != "b" || e.Model != "a" || e.ModelEff != "b" || e.Realm != "cn" || w.Header().Get("X-Wb-Model") != "cn:b" {
				t.Fatalf("compatible: %d sent=%d model=%s->%s", w.Code, len(*sent), e.Model, e.ModelEff)
			}
		})
	}
}

func TestE5Local(t *testing.T) {
	for _, model := range []string{"model-a", "cn:model-a"} {
		h, _ := newModelLimitHandler(t, ratelimit.Policy{Overrides: []ratelimit.ModelLimit{
			manLimit("cn", "model-a", 1, ratelimit.OnHitDegrade, "model-b"),
		}})
		up, sent := fakeContinueUpstream(t, func(int) (int, string) { return 200, sseOK })
		h.cfg.Upstream = up
		if model == "cn:model-a" {
			e5Catalog(t, up, `{"id":"model-b","supportsToolCall":true}`)
		}
		w := e5Chat(h, model, e5Tools)
		if w.Code != 429 || !strings.Contains(w.Body.String(), "model_limit_hold") || len(*sent) != 0 {
			t.Errorf("model=%s status=%d sent=%d %s", model, w.Code, len(*sent), w.Body)
		}
	}
}

func TestE5NoImplicitSwap(t *testing.T) {
	for _, mode := range []string{"auto-price", "ordinary-429", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			up, sent := fakeContinueUpstream(t, func(i int) (int, string) {
				if i > 1 {
					return 200, sseOK
				}
				if mode == "ordinary-429" {
					return 429, `{"code":429}`
				}
				return 429, rateLimit6004Body
			})
			h := newFallbackHandler(map[string]string{"m1": "m2"}, up)
			want := 1
			switch mode {
			case "auto-price":
				h.cfg.ModelFallback = nil
				tr := newSwitchTracker(t, ratelimit.OrderAccountFirst, nil, func() []ratelimit.UsageRow { return nil })
				if _, err := tr.ApplyPreset("balanced"); err != nil {
					t.Fatal(err)
				}
				if steps, _ := tr.ChainOf("cn", "m1"); len(steps) == 0 {
					t.Fatal("missing automatic chain")
				}
				h.cfg.ModelLimits = tr
			case "disabled":
				h.cfg.Pool.SetModelOff("u1", "m1", "")
				want = 0
			}
			if w := doFallbackChat(h, "m1"); w.Code == 200 || len(*sent) != want {
				t.Fatalf("status=%d sent=%v", w.Code, *sent)
			}
		})
	}
}

func TestE5Chain(t *testing.T) {
	for _, order := range []string{ratelimit.OrderAccountFirst, ratelimit.OrderModelFirst} {
		t.Run(order, func(t *testing.T) {
			tr := newSwitchTracker(t, order, []string{"m2", "cn:m3"}, func() []ratelimit.UsageRow { return nil })
			up, sent := fakeContinueUpstream(t, func(i int) (int, string) {
				if i == 1 {
					return 429, rateLimit6004Body
				}
				return 200, okChatSSECredit
			})
			e5Catalog(t, up, `{"id":"m2","supportsToolCall":false},{"id":"m3","supportsToolCall":true}`)
			h := newFallbackHandler(nil, up)
			h.cfg.ModelLimits = tr
			e := e6Record(t, h)
			w := e5Chat(h, "m1", e5Tools)
			if w.Code != 200 || len(*sent) != 2 || sentModel(t, (*sent)[1]) != "m3" || e.ModelEff != "m3" || e.Fidelity.UpstreamCalls != 2 || !slices.Contains(e.Fidelity.Changes, "model_fallback") {
				t.Fatalf("status=%d sent=%d model=%s->%s fidelity=%+v", w.Code, len(*sent), e.Model, e.ModelEff, e.Fidelity)
			}
		})
	}
}
