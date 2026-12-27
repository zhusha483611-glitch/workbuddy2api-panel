package server

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
	"github.com/misakano7545/workbuddy2api-panel/internal/upstream"
)

const searchChat = `{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}]}`

func searchContext() context.Context {
	return context.WithValue(context.Background(), behaviorKey{}, &upstream.ChatBehavior{Policy: livecfg.HostedSearch | livecfg.HostedImage})
}

func TestHostedSearchGate(t *testing.T) {
	for _, choice := range []string{`"none"`, `{"type":"none"}`, `{"type":"function","function":{"name":"other"}}`, `"bogus"`, `"auto"`} {
		f := &searchToolFake{}
		h := newSearchToolHandler(f)
		ctx := searchContext()
		if choice == `"auto"` {
			ctx = context.Background()
		}
		h.searchAugment(ctx, []byte(searchChat[:len(searchChat)-1]+`,"tool_choice":`+choice+`}`), "cn", serverSearchTool{Name: webSearchToolName})
		if f.chatCalls != 0 || len(f.searchQ) != 0 {
			t.Errorf("%s: chats=%d searches=%v", choice, f.chatCalls, f.searchQ)
		}
	}
}

func TestHostedSearchCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(searchContext())
	defer cancel()
	f := &searchToolFake{streams: []string{parallelSearchStream("call_2")}, onSearch: cancel}
	out, err := newSearchToolHandler(f).searchAugment(ctx, []byte(searchChat), "cn", serverSearchTool{Name: webSearchToolName})
	if f.chatCalls != 1 || len(f.searchQ) != 1 || out.body != nil || out.items != nil || out.answer != nil || err != context.Canceled {
		t.Fatal(f.chatCalls, f.searchQ, out, err)
	}
}

func TestHostedSearchFatalStopsGeneration(t *testing.T) {
	for path, body := range map[string]string{"/v1/messages": messagesBodyWithTools(`{"type":"web_search_20250305","name":"web_search"}`), "/v1/responses": `{"model":"glm-5.2","input":"hi","tools":[{"type":"web_search"}]}`} {
		f := &searchToolFake{streams: []string{parallelSearchStream("call_1")}}
		w := httptest.NewRecorder()
		newSearchToolHandler(f).ServeHTTP(w, httptest.NewRequest("POST", path, strings.NewReader(body)))
		streamError := path == "/v1/messages" && w.Code == 200 && strings.Contains(w.Body.String(), "event: error\n") && !strings.Contains(w.Body.String(), "message_stop")
		if f.chatCalls != 1 || len(f.searchQ) != 0 || (w.Code < 400 && !streamError) {
			t.Errorf("%s chats=%d searches=%v code=%d body=%s", path, f.chatCalls, f.searchQ, w.Code, w.Body.String())
		}
	}
}

func parallelSearchStream(id string) string {
	return strings.Replace(webSearchCallStream(), `"tool_calls":[`, `"tool_calls":[{"index":1,"id":"`+id+`","type":"function","function":{"name":"web_search","arguments":"{\"query\":\"second\"}"}},`, 1)
}

func TestHostedProbeRejectsInvalidBatch(t *testing.T) {
	for _, name := range []string{webSearchToolName, imageToolName} {
		stream, param := webSearchCallStream(), "query"
		if name == imageToolName {
			stream, param = imageToolCallStream(), "prompt"
		}
		for _, tc := range [][2]string{
			{"call_1", " "}, {`"function",`, `"custom",`}, {"assistant", "user"}, {name, "other"}, {param, "wrong"},
			{`"finish_reason":"tool_calls"`, `"finish_reason":"stop"`},
			{`"finish_reason":"tool_calls"`, `"finish_reason":"length"`},
			{`"finish_reason":"tool_calls"`, `"finish_reason":"content_filter"`},
			{param + `\":`, param + `\":\"a\",\"` + param + `\":`},
		} {
			f := &searchToolFake{streams: []string{strings.Replace(stream, tc[0], tc[1], 1)}}
			h := newSearchToolHandler(f)
			obj := reqBody(t, searchChat)
			calls, _, _, err := h.hostedProbe(searchContext(), obj, obj["messages"].([]any), "cn", name)
			if err == nil || len(calls) > 0 || f.chatCalls != 1 {
				t.Errorf("%s %v: calls=%v err=%v chats=%d", name, tc, calls, err, f.chatCalls)
			}
		}
	}
}

func TestHostedSearchBatches(t *testing.T) {
	for _, tc := range []struct {
		name, stream, extra string
		limit, want         int
	}{
		{"parallel", parallelSearchStream("call_2"), "", 3, 3},
		{"duplicate", parallelSearchStream("call_1"), "", 3, 0},
		{"mixed", strings.Replace(parallelSearchStream("call_2"), "web_search", "other", 1), "", 3, 0},
		{"forbidden", parallelSearchStream("call_2"), `,"parallel_tool_calls":false`, 3, 0},
		{"over budget", parallelSearchStream("call_2"), "", 1, 0},
		{"reused", webSearchCallStream(), "", 3, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			next := strings.Replace(webSearchCallStream(), "call_1", "call_3", 1)
			if tc.name == "reused" {
				next = webSearchCallStream()
			}
			f := &searchToolFake{streams: []string{tc.stream, next}}
			h := newSearchToolHandler(f)
			result, err := h.searchAugment(searchContext(), []byte(searchChat[:len(searchChat)-1]+tc.extra+`}`), "cn", serverSearchTool{Name: webSearchToolName, MaxUses: tc.limit})
			out, blocks := result.body, result.items
			if len(f.searchQ) != tc.want {
				t.Fatalf("searches=%v", f.searchQ)
			}
			if tc.want != 3 {
				if out != nil || blocks != nil || err == nil {
					t.Fatalf("missing fatal error: %s %v", out, blocks)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			msgs := reqBody(t, string(out))["messages"].([]any)
			if f.chatCalls != 2 || len(msgs) != 6 || !upstream.ValidChatHistory(msgs) || len(blocks) != 6 || f.searchQ[1] != "second" {
				t.Fatal(f.chatCalls, msgs, blocks)
			}
			for i, id := range []string{"call_1", "call_2", "call_3"} {
				if blocks[i*2].(map[string]any)["id"] != id || blocks[i*2+1].(map[string]any)["tool_use_id"] != id {
					t.Fatal(blocks)
				}
			}
		})
	}
}
