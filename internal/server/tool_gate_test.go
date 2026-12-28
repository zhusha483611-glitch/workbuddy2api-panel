package server

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/auth"
	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
)

func TestFidelityToolGate(t *testing.T) {
	const chat = `{"model":"alias","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"f","parameters":{"type":"object","properties":{"id":{"type":"integer","enum":[9007199254740993]}}}}}]}`
	const search = `{"model":"alias","input":"hi","tools":[{"type":"web_search"}]}`
	for name, body := range map[string]string{
		"chat": chat, "responses": search, "images": strings.Replace(search, "web_search", "image_generation", 1), "messages": strings.Replace(messagesBodyWithTools(msgSearch), "glm-5.2", "alias", 1),
		"escaped_image": `{"model":"real","messages":[{"role":"user","content":[{"type":"image\u005furl","image\u005furl":{"url":"data:image/png;base64,aGk="}}]}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			path := "/v1/responses"
			if name == "chat" || name == "escaped_image" {
				path = "/v1/chat/completions"
			} else if name == "messages" {
				path = "/messages"
				body = strings.Replace(body, `"stream":true`, `"stream":false`, 1)
			}
			f := &routeFake{cnCatalog: strings.Replace(routeCatalog("real"), `"maxInputTokens"`, `"supportsToolCall":false,"supportsImages":false,"maxInputTokens"`, 1)}
			h := routeTestHandler(t, f, nil, []string{"alias=real"}, false)
			h.cfg.Policy = livecfg.HostedSearch | livecfg.HostedImage
			if _, err := h.cfg.Upstream.FetchModels(&auth.Auth{UID: "c1", AccessToken: "at", Domain: "www.codebuddy.cn"}); err != nil {
				t.Fatal(err)
			}
			if m, ok := h.cfg.Upstream.ModelCapabilities("cn", "real"); !ok || !m.SupportsToolCallSet || m.SupportsToolCall {
				t.Fatal("missing fixture", m)
			}
			f.reset()
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("POST", path, strings.NewReader(body)))
			if w.Code != 400 || len(f.hosts) != 0 || !strings.Contains(w.Body.String(), `"error"`) {
				t.Fatalf("unsupported: code=%d upstream=%v %s", w.Code, f.hosts, w.Body)
			}
			if name == "escaped_image" {
				return
			}
			f.reset()
			none := `"none"`
			if name == "messages" {
				none = `{"type":"none"}`
			}
			fidelityPost(t, h, path, `{"tool_choice":`+none+`,`+body[1:])
			if len(f.hosts) != 1 {
				t.Fatalf("none: %v", f.hosts)
			}
		})
	}
	for _, mode := range []string{"passthrough", "custom", "append"} {
		t.Run("precision_"+mode, func(t *testing.T) {
			h, requests := fidelityHandler(t, false, sseOK)
			e5Catalog(t, h.cfg.Upstream, `{"id":"real","supportsToolCall":true}`)
			h.cfg.Policy, h.cfg.PromptMode, h.cfg.PromptText = livecfg.Prompt, mode, "rules"
			h.cfg.Live.Store(livecfg.Snapshot{ModelAliases: livecfg.NormalizeModelAliases([]string{"alias=real"})})
			fidelityPost(t, h, "/v1/chat/completions", chat)
			if len(*requests) != 1 || !strings.Contains((*requests)[0], "9007199254740993") || !strings.Contains((*requests)[0], `"model":"real"`) {
				t.Fatal(*requests)
			}
		})
	}
	for name, body := range map[string]string{"n": `{"n":2,` + search[1:], "limit": strings.Replace(search, `"web_search"`, `"web_search","max_uses":4`, 1)} {
		t.Run(name, func(t *testing.T) {
			f := &searchToolFake{}
			w := httptest.NewRecorder()
			newSearchToolHandler(f).ServeHTTP(w, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(body)))
			if w.Code != 400 || f.chatCalls != 0 || len(f.searchQ) != 0 {
				t.Fatalf("status=%d chats=%d searches=%d", w.Code, f.chatCalls, len(f.searchQ))
			}
		})
	}
}

func TestFidelityProbeError(t *testing.T) {
	for _, stream := range []bool{true, false} {
		f := &pipeFake{probe: strings.Replace(imageToolCallStream(), `"tool_calls"}`, `"length"}`, 1)}
		w := postImageToolReq(context.Background(), f.handler("c1", "c2"), stream)
		got := w.Body.String()
		if f.chatCalls.Load() != 1 || f.imgCalls.Load() != 0 || strings.Contains(got, "response.completed") || stream && !strings.Contains(got, "response.failed") || !stream && (w.Code != 502 || !strings.Contains(got, "hosted_tool_error")) {
			t.Errorf("status=%d stream=%t chats=%d images=%d %s", w.Code, stream, f.chatCalls.Load(), f.imgCalls.Load(), got)
		}
	}
}
