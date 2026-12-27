package server

import (
	"net/http/httptest"
	"strings"
	"testing"
)

// A result before its call cannot be replayed in order. Reject it before any generation.
func TestResponsesRejectsEarlyToolResult(t *testing.T) {
	h, reqs := fidelityHandler(t, false, testSeg2Text)
	body := `{"model":"deepseek-v4.1-flash","stream":false,"input":[` +
		`{"type":"message","role":"user","content":[{"type":"input_text","text":"run"}]},` +
		`{"type":"function_call_output","call_id":"c0","output":"ok"},` +
		`{"type":"function_call","name":"shell","arguments":"{}","call_id":"c0"},` +
		`{"type":"message","role":"user","content":[{"type":"input_text","text":"next"}]}]}`
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(body)))
	if rec.Code != 400 || len(*reqs) != 0 || !strings.Contains(rec.Body.String(), "invalid_request") {
		t.Fatalf("status=%d body=%s calls=%d", rec.Code, rec.Body, len(*reqs))
	}
}
