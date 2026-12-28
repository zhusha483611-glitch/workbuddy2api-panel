package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestE9ReturnedFinish(t *testing.T) {
	for _, path := range []string{"/v1/responses", "/v1/messages"} {
		for _, mode := range []string{"sync", "stream", "pseudo"} {
			for _, tc := range []struct{ name, frames, responses, messages string }{
				{"ok", sseOK, "completed", "end_turn"},
				{"limit", strings.Replace(sseOK, `"stop"`, `"length"`, 1), "incomplete", "max_tokens"},
				{"filter", strings.Replace(sseOK, `"stop"`, `"content_filter"`, 1), "incomplete", "refusal"},
				{"tool", strings.ReplaceAll(webSearchCallStream(), "web_search", "lookup"), "completed", "tool_use"},
				{"error", `data: {"error":{"message":"failed"}}` + "\n\n", "failed", "error"},
				{"reasoning", sseReasoningOnly, "failed", "end_turn"},
				{"hosted", webSearchCallStream(), "completed", "end_turn"},
				{"early", "", "", ""},
			} {
				t.Run(strings.TrimPrefix(path, "/v1/")+"/"+mode+"/"+tc.name, func(t *testing.T) {
					frames := tc.frames
					if tc.name == "error" && mode == "stream" {
						// Force a protocol error after the first visible delta.
						frames = strings.Split(sseOK, "\n\n")[0] + "\n\n" + frames
					}
					f := &searchToolFake{streams: []string{frames, sseOK}}
					h := newSearchToolHandler(f)
					h.cfg.PseudoStream = mode == "pseudo"
					body, want := messagesBodyWithTools(msgClient), tc.messages
					if tc.name == "hosted" {
						body = messagesBodyWithTools(`{"type":"web_search_20250305","name":"web_search"}`)
					}
					if path == "/v1/responses" {
						body, want = `{"model":"glm-5.2","input":"hi","stream":true,"tools":[{"type":"function","name":"lookup","parameters":{"type":"object"}}]}`, tc.responses
						if tc.name == "hosted" {
							body = `{"stream":true,` + hostedSearchRequest[1:]
						}
					}
					if mode == "sync" {
						body = strings.Replace(body, `"stream":true`, `"stream":false`, 1)
					}
					if tc.name == "early" {
						body = `{`
					}
					tr := &requestTrace{path: path}
					r := httptest.NewRequest("POST", path, strings.NewReader(body))
					w := httptest.NewRecorder()
					h.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestTraceKey{}, tr)))
					wire := w.Body.String()
					marker := `"stop_reason":"` + want + `"`
					if path == "/v1/responses" {
						marker = `"status":"` + want + `"`
						if mode != "sync" {
							marker = "event: response." + want + "\n"
						}
					}
					if want == "error" || want == "failed" {
						marker = `"error":`
						if mode != "sync" {
							marker = "event: error\n"
							if want == "failed" {
								marker = "event: response.failed\n"
							}
						}
					}
					if tc.name == "early" {
						marker = `"error":`
						if w.Code != http.StatusBadRequest || f.chatCalls != 0 || tr.stat != nil {
							t.Errorf("rejected request: status=%d calls=%d stat=%v", w.Code, f.chatCalls, tr.stat != nil)
						}
					}
					if !strings.Contains(wire, marker) || (tc.name == "hosted" && len(f.searchQ) != 1) {
						t.Fatalf("unexpected delivery %d: %s", w.Code, wire)
					}
					if got := tr.event(w.Code).Fidelity.ReturnedFinish; got != want {
						t.Fatalf("returned %q want %q", got, want)
					}
				})
			}
		}
	}
}

type e9FlushFailure struct {
	*httptest.ResponseRecorder
	terminal      string
	beforeFailure func()
	failed        bool
}

func (w *e9FlushFailure) FlushError() error {
	if strings.Contains(w.Body.String(), w.terminal) {
		if w.beforeFailure != nil {
			w.beforeFailure()
		}
		w.failed = true
		return io.ErrClosedPipe
	}
	w.Flush()
	return nil
}

func TestE9TerminalFlushError(t *testing.T) {
	for path, terminal := range map[string]string{"/v1/responses": "event: response.completed", "/v1/messages": "event: message_stop"} {
		for _, pseudo := range []bool{false, true} {
			h, _ := fidelityHandler(t, true, sseOK)
			h.cfg.PseudoStream = pseudo
			body := messagesBodyWithTools(msgClient)
			if path == "/v1/responses" {
				body = `{"model":"glm-5.2","input":"hi","stream":true,"store":true}`
			}
			w := &e9FlushFailure{ResponseRecorder: httptest.NewRecorder(), terminal: terminal}
			var id string
			if path == "/v1/responses" {
				w.beforeFailure = func() {
					_, data, _ := strings.Cut(w.Body.String(), "event: response.created\ndata: ")
					var created struct{ Response struct{ ID string } }
					if err := json.NewDecoder(strings.NewReader(data)).Decode(&created); err != nil || created.Response.ID == "" {
						t.Fatalf("missing response id: %s", w.Body)
					}
					id = created.Response.ID
					if _, ok := h.respStore.body(id); ok {
						t.Errorf("pseudo=%v GET visible before terminal flush", pseudo)
					}
					if _, _, ok := h.respStore.history(id); ok {
						t.Errorf("pseudo=%v replayable before terminal flush", pseudo)
					}
					if _, _, ok, cancelled := h.respStore.cancel(id); !ok || cancelled {
						t.Errorf("pseudo=%v cancel must conflict during terminal flush", pseudo)
					}
				}
			}
			tr := &requestTrace{path: path}
			r := httptest.NewRequest("POST", path, strings.NewReader(body))
			h.ServeHTTP(&responseObserver{ResponseWriter: w}, r.WithContext(context.WithValue(r.Context(), requestTraceKey{}, tr)))
			if got := tr.event(w.Code).Fidelity.ReturnedFinish; !w.failed || tr.stat == nil || got != "" {
				t.Errorf("%s pseudo=%v flush failed=%v finish=%q", path, pseudo, w.failed, got)
			}
			if path == "/v1/responses" {
				get := httptest.NewRecorder()
				h.ServeHTTP(get, httptest.NewRequest("GET", path+"/"+id, nil))
				if get.Code != http.StatusNotFound || len(h.respStore.byID) != 0 || h.respStore.bytes != 0 {
					t.Errorf("pseudo=%v after failed flush: GET=%d records=%d bytes=%d", pseudo, get.Code, len(h.respStore.byID), h.respStore.bytes)
				}
			}
		}
	}
}

type e9Disconnect struct {
	http.ResponseWriter
	terminal string
	failed   bool
}

func (w *e9Disconnect) Write(p []byte) (int, error) {
	if strings.Contains(string(p), w.terminal) {
		w.failed = true
		return 0, io.ErrClosedPipe
	}
	return w.ResponseWriter.Write(p)
}

func TestE9Undelivered(t *testing.T) {
	for path, terminal := range map[string]string{"/v1/responses": "event: response.completed", "/messages": "event: message_stop"} {
		for _, stream := range []bool{true, false} {
			h, _ := fidelityHandler(t, true, sseOK)
			body := messagesBodyWithTools(msgClient)
			if path == "/v1/responses" {
				body = `{"model":"glm-5.2","input":"hi","stream":true,"store":true}`
			}
			if !stream {
				terminal = ""
				body = strings.Replace(body, `"stream":true`, `"stream":false`, 1)
			}
			w := &e9Disconnect{ResponseWriter: httptest.NewRecorder(), terminal: terminal}
			tr := &requestTrace{path: path}
			r := httptest.NewRequest("POST", path, strings.NewReader(body))
			h.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestTraceKey{}, tr)))
			if path == "/v1/responses" && (len(h.respStore.byID) != 0 || h.respStore.bytes != 0) {
				t.Errorf("stream=%v undelivered response retained %d records, %d bytes", stream, len(h.respStore.byID), h.respStore.bytes)
			}
			if got := tr.event(200).Fidelity.ReturnedFinish; !w.failed || got != "" {
				t.Fatalf("%s disconnected=%v finish=%q", path, w.failed, got)
			}
		}
	}
}
