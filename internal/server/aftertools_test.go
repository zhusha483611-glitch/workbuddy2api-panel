package server

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/auth"
	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
	"github.com/misakano7545/workbuddy2api-panel/internal/upstream"
)

// afterToolsInserted 判断出站 body 里是否已把空 assistant 插在工具结果与尾部 user 之间。
func afterToolsInserted(raw string) bool {
	var obj struct {
		Messages []map[string]any `json:"messages"`
	}
	if json.Unmarshal([]byte(raw), &obj) != nil {
		return false
	}
	for i, m := range obj.Messages {
		if m["role"] != "assistant" || m["content"] != "" {
			continue
		}
		if i+1 < len(obj.Messages) && obj.Messages[i+1]["role"] == "user" {
			return true
		}
	}
	return false
}

func TestChatAfterToolsRefusalPreservesHistory(t *testing.T) {
	upstream.ResetAfterToolsMemory()
	defer upstream.ResetAfterToolsMemory()

	const refuse = `{"code":11153,"msg":"the conversation must end with a user message"}`
	const reqBody = `{"model":"glm-5.2","messages":[` +
		`{"role":"user","content":"hi"},` +
		`{"role":"assistant","content":"","tool_calls":[{"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}]},` +
		`{"role":"tool","tool_call_id":"c1","content":"ok"},` +
		`{"role":"user","content":"continue"}]}`

	var bodies []string
	up := &upstream.Client{
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			b := []byte(readUpstreamBody(r))
			bodies = append(bodies, string(b))
			status, body := 200, sseOK
			if !afterToolsInserted(string(b)) {
				status, body = 400, refuse
			}
			return &http.Response{
				StatusCode: status,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(body)),
			}, nil
		})},
		ChatBaseCN:    "https://fake.example",
		BillingBaseCN: "https://fake.example",
	}
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up, APIKey: "sk-test"})

	post := func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(reqBody))
		req.Header.Set("Authorization", "Bearer sk-test")
		h.ServeHTTP(rec, req)
		return rec
	}

	for i, policy := range []livecfg.Policy{0, livecfg.History, 0} {
		h.cfg.Policy = policy
		if i == 1 {
			upstream.RememberAfterTools("glm-5.2")
		}
		rec := post()
		if rec.Code != 400 || !strings.Contains(rec.Body.String(), "must end with a user message") || len(bodies) != i+1 || afterToolsInserted(bodies[i]) {
			t.Fatalf("code=%d body=%s requests=%v", rec.Code, rec.Body.String(), bodies)
		}
		if i == 0 && upstream.AfterToolsRemembered("glm-5.2") {
			t.Fatal("learned a rewrite from 11153")
		}
		if st, _ := p.Status("u1"); st.Cooling || st.Disabled || st.ConsecutiveFails != 0 || st.ErrTotal != 0 {
			t.Errorf("11153 不得罚号: %+v", st)
		}
	}
}

// TestChatAfterToolsRefusalWithoutFixableShapeFailsFast 形态不符（无法插 assistant）时
// 仍归类请求级参数错误（400 透传原文），不轮转整池、不罚号。
func TestChatAfterToolsRefusalWithoutFixableShapeFailsFast(t *testing.T) {
	upstream.ResetAfterToolsMemory()
	defer upstream.ResetAfterToolsMemory()

	// 结尾是 assistant（prefill）：ReplyAfterTools 不会改，11153 仍被拒。
	const refuse = `{"code":11153,"msg":"the conversation must end with a user message"}`
	var calls int
	up := newFakeUpstream(t, func(string) (int, string, bool) {
		calls++
		return 400, refuse, false
	})
	p := testPoolWith(
		&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "u2", AccessToken: "at2", ExpiresAt: 9999999999},
	)
	h := NewHandler(Config{Pool: p, Upstream: up, APIKey: "sk-test"})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"x"}]}`))
	req.Header.Set("Authorization", "Bearer sk-test")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("code=%d body=%s want 400", rec.Code, rec.Body.String())
	}
	if calls != 1 {
		t.Fatalf("请求级拒绝不应轮转整池：calls=%d", calls)
	}
	for _, uid := range []string{"u1", "u2"} {
		if st, _ := p.Status(uid); st.Cooling || st.ConsecutiveFails != 0 || st.ErrTotal != 0 {
			t.Errorf("%s 不应被罚: %+v", uid, st)
		}
	}
}
