package server

import (
	"net/http"
	"strings"
	"time"

	"github.com/misakano7545/workbuddy2api-panel/internal/upstream"
)

// 11-128 / 11128「请求被拦截，请重新发送」的同请求重发预算：
// 最多 2 次，按 400ms/800ms 退避（与上游 2.3.1 的 RESEND_ATTEMPTS/RESEND_DELAY_MS 同口径）。
// 包级 var 只为测试把等待压到毫秒级；线上不要改。
var (
	advisoryResendMax  = 2
	advisoryResendBase = 400 * time.Millisecond
)

// 渠道拒收与内容审核共用业务码，不能仅凭「重新发送」字样重放。
func isAdvisoryResponse(status int, body []byte) bool {
	if status != http.StatusBadRequest || !upstream.IsAdvisoryBlock(string(body)) {
		return false
	}
	var block map[string]any
	if decodeRequestObject(body, &block) != nil || block["error"] != nil || upstream.HasGenerationEvidence(block) {
		return false
	}
	switch asString(block["code"]) {
	case "11-128", "11128":
		msg := strings.ToLower(strings.TrimSpace(asString(block["msg"])))
		return msg == "request illegal" || msg == "illegal api invocation from an unapproved channel"
	}
	return false
}
