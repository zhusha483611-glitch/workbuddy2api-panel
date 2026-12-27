package server

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/auth"
)

// TestChatEmptyContentFailsFastWithoutPenalty 上游 11151（a message has empty content）
// 是**请求内容**级错误：历史里某个 text 段是空串/缺失，同一 body 换任何账号都会被同
// 一处拒绝。这里钉住上游拒绝的出口：
//
//   - 只打一次上游（不轮转全池，否则 MaxRotate 次白打 + 每号一笔连败）；
//   - 末端 400 + 上游原文透传（不能报成 503「账号不可用」，那会让客户端对必然失败的
//     请求无限重试）；
//   - 账号零惩罚（不冷却/不熔断/不加 err_total/不喂连败）。
func TestChatEmptyContentFailsFastWithoutPenalty(t *testing.T) {
	calls := map[string]int{}
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		calls[authz]++
		return 400, `{"code":11151,"msg":"a message has empty content","requestId":"eee111511"}`, false
	})
	p := testPoolWith(
		&auth.Auth{UID: "ec1", AccessToken: "at-ec1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "ec2", AccessToken: "at-ec2", ExpiresAt: 9999999999},
	)
	h := NewHandler(Config{Pool: p, Upstream: up})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}]}`)))

	if rec.Code != 400 {
		t.Fatalf("code=%d body=%s (want 400 fail-fast，非 503)", rec.Code, rec.Body)
	}
	if !strings.Contains(rec.Body.String(), "11151") {
		t.Errorf("400 body 应透传上游原文: %s", rec.Body)
	}
	if calls["Bearer at-ec1"] != 1 || calls["Bearer at-ec2"] != 0 {
		t.Errorf("calls=%v want 只打一次上游（不轮转）", calls)
	}
	st, _ := p.Status("ec1")
	if st.Cooling || st.Disabled || st.ErrTotal != 0 || st.BreakerFails != 0 || st.ConsecutiveFails != 0 {
		t.Errorf("ErrEmptyContent 不得惩罚账号: %+v", st)
	}
}

func TestChatEmptyTextPartRejectedBeforeUpstream(t *testing.T) {
	for _, model := range []string{"glm-5.2", "deepseek-v4.1-flash"} {
		t.Run(model, func(t *testing.T) {
			h, requests := fidelityHandler(t, false, testSeg2Text)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(
				`{"model":"`+model+`","messages":[{"role":"user","content":[{"type":"text","text":""}]}]}`)))

			if rec.Code != 400 || len(*requests) != 0 || !strings.Contains(rec.Body.String(), "invalid_request") {
				t.Fatalf("status=%d calls=%d body=%s", rec.Code, len(*requests), rec.Body)
			}
		})
	}
}
