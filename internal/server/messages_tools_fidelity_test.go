package server

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
)

const msgSearch = `{"type":"web_search_20250305","name":"web_search"}`
const msgClient = `{"name":"lookup","input_schema":{"type":"object"}}`

func TestD6MessagesGate(t *testing.T) {
	for _, tc := range []struct {
		tools, choice string
		policy        livecfg.Policy
	}{
		{msgSearch, "", 0}, {msgSearch, "", livecfg.HostedImage},
		{msgSearch + "," + msgClient, "", livecfg.HostedSearch}, {msgSearch + "," + msgSearch, "", livecfg.HostedSearch},
		{`{"name":"web_search"}`, "", livecfg.HostedSearch}, {`{"type":"web_search_any","name":"web_search"}`, "", livecfg.HostedSearch},
		{msgSearch, `{"type":"any"}`, livecfg.HostedSearch}, {msgSearch, `{"type":"tool","name":"web_search"}`, livecfg.HostedSearch},
		{msgSearch, `{"type":"auto","name":"web_search"}`, livecfg.HostedSearch},
		{msgSearch, `{"type":"auto","disable_parallel_tool_use":null}`, livecfg.HostedSearch},
		{msgSearch[:len(msgSearch)-1] + `,"allowed_domains":["example.org"]}`, "", livecfg.HostedSearch},
		{msgSearch[:len(msgSearch)-1] + `,"max_uses":1.00000000000000001}`, "", livecfg.HostedSearch},
		{msgSearch[:len(msgSearch)-1] + `,"max_uses":0}`, "", livecfg.HostedSearch},
		{msgSearch[:len(msgSearch)-1] + `,"max_uses":4}`, "", livecfg.HostedSearch},
		{msgSearch[:len(msgSearch)-1] + `,"max_uses":"1"}`, "", livecfg.HostedSearch},
	} {
		f := &searchToolFake{}
		h := newSearchToolHandler(f)
		h.cfg.Policy = tc.policy
		body := messagesBodyWithTools(tc.tools)
		if tc.choice != "" {
			body = body[:len(body)-1] + `,"tool_choice":` + tc.choice + `}`
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/messages", strings.NewReader(body)))
		if w.Code != 400 || !strings.Contains(w.Body.String(), `"invalid_request_error"`) || f.chatCalls != 0 || len(f.searchQ) != 0 {
			t.Errorf("%v: status=%d chats=%d searches=%d", tc, w.Code, f.chatCalls, len(f.searchQ))
		}
	}
	for _, choice := range []string{`"none"`, `{"type":"none"}`} {
		f := &searchToolFake{streams: []string{sseOK}}
		h := newSearchToolHandler(f)
		h.cfg.Policy = 0
		body := messagesBodyWithTools(msgSearch)
		body = body[:len(body)-1] + `,"tool_choice":` + choice + `}`
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/messages", strings.NewReader(body)))
		if w.Code != 200 || f.chatCalls != 1 || len(f.searchQ) != 0 || strings.Contains(f.chatBodies[0], `"tools"`) || !strings.Contains(w.Body.String(), `"stop_reason":"end_turn"`) {
			t.Errorf("%v: %v %s", choice, f.chatBodies, w.Body.String())
		}
	}
}

func TestD6MessagesSearch(t *testing.T) {
	for _, parallel := range []bool{false, true} {
		f := &searchToolFake{}
		if parallel {
			f.streams = []string{parallelSearchStream("call_2")}
		}
		h := newSearchToolHandler(f)
		h.cfg.PseudoStream = true
		tool := msgSearch[:len(msgSearch)-1] + `,"max_uses":1}`
		if parallel {
			tool = msgSearch
		}
		body := messagesBodyWithTools(tool)
		body = body[:len(body)-1] + `,"tool_choice":{"type":"auto","disable_parallel_tool_use":true}}`
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/messages", strings.NewReader(body)))
		got := w.Body.String()
		if f.chatCalls < 1 || reqBody(t, f.chatBodies[0])["parallel_tool_calls"] != false {
			t.Fatal(f.chatBodies)
		}
		if parallel {
			if f.chatCalls != 1 || len(f.searchQ) != 0 || (w.Code < 400 && !strings.Contains(got, "event: error")) || strings.Contains(got, "message_stop") {
				t.Fatal(f.chatCalls, f.searchQ, got)
			}
		} else if f.chatCalls != 2 || len(f.searchQ) != 1 || strings.Count(got, `"id":"call_1"`) != 1 || strings.Count(got, `"tool_use_id":"call_1"`) != 1 || strings.Count(got, "event: message_stop") != 1 {
			t.Fatal(f.chatCalls, f.searchQ, got)
		}
	}
}

func TestD6MessagesBatch(t *testing.T) {
	for _, tc := range []struct {
		name, stream  string
		serial, valid bool
	}{
		{"parallel", parallelSearchStream("call_2"), false, true},
		{"serial", parallelSearchStream("call_2"), true, false},
		{"duplicate", parallelSearchStream("call_1"), false, false},
		{"bad args", strings.Replace(parallelSearchStream("call_2"), `{\"query\":\"second\"}`, `[]`, 1), false, false},
		{"no finish", strings.Split(webSearchCallStream(), "\n\n")[0] + "\n\n", false, false},
		{"late error", strings.Replace(webSearchCallStream(), "data: [DONE]", `data: {"error":{"message":"failed"}}`, 1), false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			rw := &messagesWriter{ResponseWriter: rec, stream: true, serial: tc.serial}
			rw.Header().Set("Content-Type", "text/event-stream")
			if _, err := rw.Write([]byte(tc.stream)); err != nil {
				t.Fatal(err)
			}
			rw.finish()
			got := rec.Body.String()
			if !tc.valid {
				if strings.Count(got, "event: error\n") != 1 || strings.Contains(got, "message_stop") || strings.Contains(got, "tool_use") || strings.Contains(got, "input_json_delta") {
					t.Fatal(got)
				}
				return
			}
			want := "message_start content_block_start content_block_delta content_block_stop content_block_start content_block_delta content_block_stop message_delta message_stop"
			if strings.Join(sseTypes(got), " ") != want || strings.Index(got, "call_1") < 0 || strings.Index(got, "call_2") < strings.Index(got, "call_1") {
				t.Fatal(got)
			}
		})
	}
}

func TestD6MessagesTerminals(t *testing.T) {
	for _, mode := range []string{"sync", "stream", "pseudo"} {
		for reason, want := range map[string]string{"tool_calls": "tool_use", "length": "max_tokens", "content_filter": "refusal"} {
			t.Run(mode+"/"+reason, func(t *testing.T) {
				stream := strings.NewReplacer("web_search", "lookup", `\"玉林 电梯 维保\"`, "9007199254740993", `"finish_reason":"tool_calls"`, `"finish_reason":"`+reason+`"`).Replace(webSearchCallStream())
				f := &searchToolFake{streams: []string{stream}}
				h := newSearchToolHandler(f)
				h.cfg.PseudoStream = mode == "pseudo"
				body := messagesBodyWithTools(msgClient)
				body = body[:len(body)-1] + `,"tool_choice":{"type":"auto","disable_parallel_tool_use":true}}`
				if mode == "sync" {
					body = strings.Replace(body, `"stream":true`, `"stream":false`, 1)
				}
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/messages", strings.NewReader(body)))
				got := w.Body.String()
				if w.Code != 200 || f.chatCalls != 1 || reqBody(t, f.chatBodies[0])["parallel_tool_calls"] != false || strings.Count(got, `"stop_reason":"`+want+`"`) != 1 {
					t.Fatalf("%v %s", f.chatBodies, got)
				}
				if mode != "sync" && (strings.Count(got, "event: message_stop\n") != 1 || strings.Count(got, "event: message_delta\n") != 1 || strings.Contains(got, "event: error")) {
					t.Fatal(got)
				}
				for _, s := range []string{`"type":"tool_use"`, `"id":"call_1"`, "9007199254740993"} {
					if strings.Contains(got, s) != (want == "tool_use") {
						t.Fatal(got)
					}
				}
			})
		}
	}
}
