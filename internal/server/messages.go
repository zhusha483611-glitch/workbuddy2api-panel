// messages.go Anthropic Messages 入站：POST /v1/messages 与 /messages ↔ 现有 chatCompletions。
// 不存会话；客户端每轮带全量 messages。无签名 thinking 对应 reasoning_content，
// 不能保持来源或签名的内容在执行托管工具之前拒绝。
// output_config.format=json_schema 映射为 response_format，schema 原样保留并补 name/strict。
// 服务端工具：web_search 有网关侧执行器（见 searchtool.go，探测→检索→结果注入）；
// 其余（code_execution / bash_* …）没有执行器，明确拒绝。
// usage 语义对齐 relaykit：input_tokens 不含缓存读/写（Claude 口径），截断映射 max_tokens。
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/misakano7545/workbuddy2api-panel/internal/httpauth"
	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
	"github.com/misakano7545/workbuddy2api-panel/internal/upstream"
)

func (h *Handler) withAnthropicAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// 官方 SDK 用 x-api-key，不是 Bearer。空 Authorization 时提升，再走同一套比较。
		if r.Header.Get("Authorization") == "" {
			if k := r.Header.Get("x-api-key"); k != "" {
				r.Header.Set("Authorization", "Bearer "+k)
			}
		}
		if !httpauth.VerifyBearer(r, h.loadLive().APIKey) {
			writeAnthropicError(w, http.StatusUnauthorized, "authentication_error", "missing or invalid API key")
			return
		}
		next(w, r)
	}
}

// withDualAuth 同时接受 Bearer 与 Anthropic 的 x-api-key 两种携带方式。
//
// 存在的理由：GET /v1/models 是双协议共用端点。Anthropic 官方 SDK 用 x-api-key
// 认证（与 POST /v1/messages 一致），OpenAI 系客户端用 Authorization: Bearer；
// 此前该端点只挂 withAuth，Anthropic 侧的模型发现必然 401——同一份 API Key
// 能调通 /v1/messages 却列不出模型，属路由挂载的对称性缺失而非设计取舍。
//
// 错误形状按请求方选：带 x-api-key 或 anthropic-version 的按 Anthropic 口径回
// （type: error / error.type: authentication_error），否则维持 OpenAI 口径
// （error.type: api_error / error.code: invalid_api_key），两类 SDK 都能正确解析。
func (h *Handler) withDualAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Anthropic 侧：空 Authorization 时把 x-api-key 提升到标准头，复用同一套比较。
		if r.Header.Get("Authorization") == "" {
			if k := r.Header.Get("x-api-key"); k != "" {
				r.Header.Set("Authorization", "Bearer "+k)
			}
		}
		if !httpauth.VerifyBearer(r, h.loadLive().APIKey) {
			if r.Header.Get("x-api-key") != "" || r.Header.Get("anthropic-version") != "" {
				writeAnthropicError(w, http.StatusUnauthorized, "authentication_error", "missing or invalid API key")
				return
			}
			writeOpenAIError(w, http.StatusUnauthorized, "invalid_api_key", "missing or invalid API key")
			return
		}
		next(w, r)
	}
}

func (h *Handler) messages(w http.ResponseWriter, r *http.Request) {
	rw := &messagesWriter{ResponseWriter: w}
	defer rw.delivery.record(r)
	errWire := protocolJSONWriter{w, &rw.delivery, "error"}
	body, berr := h.readBody(w, r)
	if berr != nil {
		h.writeBodyError(errWire, berr, true)
		return
	}
	chat, srv, err := messagesToChat(body)
	if err != nil {
		writeAnthropicError(errWire, http.StatusBadRequest, "invalid_request_error", err.Error())
		return
	}
	var peek struct {
		Stream   bool  `json:"stream"`
		Parallel *bool `json:"parallel_tool_calls"`
		Choice   any   `json:"tool_choice"`
	}
	_ = json.Unmarshal(chat, &peek)
	r2 := r.Clone(r.Context())
	r2.Body = io.NopCloser(bytes.NewReader(chat))
	r2.ContentLength = int64(len(chat))
	rw.stream = peek.Stream
	rw.noTools = peek.Choice == "none" || len(srv) > 0
	rw.serial = peek.Parallel != nil && !*peek.Parallel
	var augment hostedAugment
	if len(srv) > 0 {
		if !chatBehavior(r.Context()).Policy.Allows(livecfg.HostedSearch) {
			writeAnthropicError(errWire, http.StatusBadRequest, "invalid_request_error", "hosted web_search is not authorized")
			return
		}
		augment = func(ctx context.Context, body []byte, realm string) (hostedResult, error) {
			result, err := h.searchAugment(ctx, body, realm, srv[0])
			rw.prelude = result.items
			return result, err
		}
	}
	h.serveChat(rw, r2, augment)
	if r.Context().Err() != nil && !rw.hdrSent {
		w.WriteHeader(499)
		return
	}
	rw.finish()
}

// countTokens POST /v1/messages/count_tokens：Anthropic 官方计数端点。
// Claude Code 上下文将满时会先调它决定要不要压缩；上游没有计数接口，只能本地估算。
// 估算值只影响客户端何时压缩，不影响真实请求，偏差不致命；缺了这个端点客户端直接报错。
func (h *Handler) countTokens(w http.ResponseWriter, r *http.Request) {
	raw, berr := h.readBody(w, r)
	if berr != nil {
		h.writeBodyError(w, berr, true)
		return
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		writeAnthropicError(w, http.StatusBadRequest, "invalid_request_error", "invalid JSON: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"input_tokens": estimateTokens(obj)})
}

// estimateTokens 走一遍请求 JSON 数所有字符串叶子：CJK 1 字≈1 token、其余 4 字符≈1 token。
// 图片（source.data 的 base64）按每张固定 1600 算，绝不按字符数算——否则一张截图就能把
// 估算顶到几十万，客户端会误判上下文已满。
//
// shortcut: 不区分字段语义（连 model 名、工具名一起算），几千 token 量级的误差在压缩阈值
// 面前可以忽略；要精确得上游提供计数接口。
func estimateTokens(v any) int {
	switch x := v.(type) {
	case string:
		return textTokens(x)
	case []any:
		n := 0
		for _, it := range x {
			n += estimateTokens(it)
		}
		return n
	case map[string]any:
		n := 0
		for k, it := range x {
			if k == "data" {
				n += 1600 // 图片 base64 只可能出现在 source.data
				continue
			}
			n += estimateTokens(it)
		}
		return n
	}
	return 0
}

func textTokens(s string) int {
	cjk, other := 0, 0
	for _, r := range s {
		if unicode.Is(unicode.Han, r) || unicode.Is(unicode.Hiragana, r) ||
			unicode.Is(unicode.Katakana, r) || unicode.Is(unicode.Hangul, r) {
			cjk++
		} else {
			other++
		}
	}
	return cjk + (other+3)/4
}

func writeAnthropicError(w http.ResponseWriter, status int, typ, msg string) {
	writeJSON(w, status, map[string]any{
		"type":  "error",
		"error": map[string]any{"type": typ, "message": msg},
	})
}

// responseFormatFromMessages 把 Anthropic 结构化输出 output_config.format
// 映射成上游 chat 的 response_format。Anthropic 的格式是 {type:"json_schema",schema:...}，
// 没有 name/strict；这里补齐 OpenAI 形状。
func responseFormatFromMessages(obj map[string]any) map[string]any {
	oc, _ := obj["output_config"].(map[string]any)
	if oc == nil {
		return nil
	}
	f, _ := oc["format"].(map[string]any)
	if len(f) != 2 || f["type"] != "json_schema" {
		return nil
	}
	schema, ok := f["schema"].(map[string]any)
	if !ok {
		return nil
	}
	return map[string]any{
		"type": "json_schema",
		"json_schema": map[string]any{
			"name":   "response",
			"strict": true,
			"schema": schema,
		},
	}
}

func messagesToChat(src []byte) ([]byte, []serverSearchTool, error) {
	var obj map[string]any
	dec := json.NewDecoder(bytes.NewReader(src))
	dec.UseNumber() // tool_use.input may contain IDs larger than 2^53.
	if err := dec.Decode(&obj); err != nil || len(bytes.TrimSpace(src[dec.InputOffset():])) != 0 {
		return nil, nil, errors.New("invalid messages request")
	}
	out := map[string]any{}
	for k, v := range obj {
		switch k {
		case "model", "stream", "temperature", "top_p", "top_k", "max_tokens", "thinking", "cache_control":
			out[k] = v
		case "stop_sequences", "metadata", "tool_choice", "tools", "output_config", "system", "messages":
			// Mapped below.
		default:
			return nil, nil, errors.New("unsupported Messages option")
		}
	}
	if v, ok := obj["stop_sequences"]; ok {
		out["stop"] = v
	}
	if obj["metadata"] != nil {
		md, ok := obj["metadata"].(map[string]any)
		if !ok || len(md) > 1 || (len(md) == 1 && md["user_id"] == nil) {
			return nil, nil, errors.New("unsupported metadata")
		}
		if u, ok := md["user_id"]; ok {
			out["user"] = u
		}
	}
	switch tc := obj["tool_choice"].(type) {
	case string:
		if tc != "none" && tc != "auto" && tc != "required" {
			return nil, nil, errors.New("invalid tool_choice")
		}
		out["tool_choice"] = tc
	case map[string]any:
		c, ok := mapAnthropicToolChoice(tc)
		if !ok {
			return nil, nil, errors.New("invalid tool_choice")
		}
		out["tool_choice"] = c
		if dis, ok := tc["disable_parallel_tool_use"].(bool); ok {
			out["parallel_tool_calls"] = !dis
		} else if _, present := tc["disable_parallel_tool_use"]; present {
			return nil, nil, errors.New("invalid disable_parallel_tool_use")
		}
	case nil:
	default:
		return nil, nil, errors.New("invalid tool_choice")
	}
	var tools []any
	var skipped []string
	var srv []serverSearchTool
	if raw, ok := obj["tools"].([]any); ok {
		tools, skipped, srv = anthropicTools(raw)
		if len(skipped) > 0 || len(tools)+len(srv) != len(raw) {
			return nil, nil, errors.New("unsupported tool declaration")
		}
		if len(srv) > 0 {
			if len(raw) != 1 {
				return nil, nil, errors.New("web_search cannot be combined with other tools")
			}
			switch out["tool_choice"] {
			case "none":
				srv = nil
			case nil, "auto":
				if srv[0].MaxUses > webSearchMaxUses {
					return nil, nil, errors.New("web_search max_uses exceeds supported limit")
				}
			default:
				return nil, nil, errors.New("forced hosted tool choice is unsupported")
			}
		}
		if len(tools) > 0 {
			out["tools"] = tools
		}
	} else if obj["tools"] != nil {
		return nil, nil, errors.New("tools must be an array")
	}
	th, _ := obj["thinking"].(map[string]any)
	if obj["thinking"] != nil && th == nil {
		return nil, nil, errors.New("thinking must be an object")
	}
	if obj["output_config"] != nil {
		config, ok := obj["output_config"].(map[string]any)
		if !ok {
			return nil, nil, errors.New("invalid output_config")
		}
		for key, v := range config {
			switch key {
			case "effort":
				effort, ok := v.(string)
				if !ok || effort == "" || th["type"] == "disabled" {
					return nil, nil, errors.New("invalid or conflicting effort")
				}
				out["reasoning_effort"] = effort
			case "format":
				rf := responseFormatFromMessages(obj)
				if rf == nil {
					return nil, nil, errors.New("unsupported output_config.format")
				}
				out["response_format"] = rf
			default:
				return nil, nil, errors.New("unsupported output_config option")
			}
		}
	}
	msgs := []any{}
	if sys := obj["system"]; sys != nil {
		switch s := sys.(type) {
		case string:
		case []any:
			for _, block := range s {
				m, _ := block.(map[string]any)
				if _, ok := m["text"].(string); !ok || m["type"] != "text" {
					return nil, nil, errors.New("expected system text blocks")
				}
			}
		default:
			return nil, nil, errors.New("invalid system")
		}
		msgs = append(msgs, map[string]any{"role": "system", "content": sys})
	}
	in, ok := obj["messages"].([]any)
	if !ok || len(in) == 0 {
		return nil, nil, errors.New("messages must be a non-empty array")
	}
	for _, raw := range in {
		m, _ := raw.(map[string]any)
		role, _ := m["role"].(string)
		if len(m) != 2 || (role != "user" && role != "assistant") {
			return nil, nil, errors.New("invalid message role")
		}
		switch c := m["content"].(type) {
		case string:
			msgs = append(msgs, map[string]any{"role": role, "content": c})
		case []any:
			converted := blocksToMessages(role, c)
			if len(converted) == 0 {
				return nil, nil, errors.New("unsupported or misplaced message block")
			}
			msgs = append(msgs, converted...)
		default:
			return nil, nil, errors.New("invalid message content")
		}
	}
	if !upstream.ValidChatHistory(msgs) {
		return nil, nil, errors.New("invalid message history")
	}
	out["messages"] = msgs
	b, err := json.Marshal(out)
	if err != nil {
		return nil, nil, err
	}
	return b, srv, nil
}

func mapAnthropicToolChoice(m map[string]any) (any, bool) {
	for key := range m {
		if key != "type" && key != "disable_parallel_tool_use" && !(key == "name" && m["type"] == "tool") {
			return nil, false
		}
	}
	switch asString(m["type"]) {
	case "auto":
		return "auto", true
	case "any":
		return "required", true
	case "none":
		return "none", true
	case "tool":
		name, ok := m["name"].(string)
		return map[string]any{"type": "function", "function": map[string]any{"name": name}}, ok && strings.TrimSpace(name) != ""
	default:
		return nil, false
	}
}

// anthropicTools 分三类：客户端自己执行的工具保留、本网关有执行器的服务端工具交给
// 探测阶段（见 searchtool.go）、其余服务端工具返回名字供入口拒绝。
// 带 input_schema 的（含 type=custom / 缺 type）原样变成 function。
func anthropicTools(tools []any) (out []any, skipped []string, srv []serverSearchTool) {
	out = make([]any, 0, len(tools))
	for _, t := range tools {
		m, ok := t.(map[string]any)
		if !ok {
			continue
		}
		if m["type"] == "function" && m["function"] != nil {
			out = append(out, m)
			continue
		}
		if _, ok := m["input_schema"]; !ok || (m["type"] != nil && m["type"] != "custom") {
			if tool, ok := messagesWebSearch(m); ok {
				srv = append(srv, tool)
				continue
			}
			if n := toolLabel(m); n != "" {
				skipped = append(skipped, n)
			}
			continue
		}
		name, _ := m["name"].(string)
		fn := map[string]any{"name": name}
		if d, ok := m["description"]; ok {
			fn["description"] = d
		}
		if strict, ok := m["strict"]; ok {
			fn["strict"] = strict
		}
		fn["parameters"] = m["input_schema"]
		out = append(out, map[string]any{"type": "function", "function": fn})
	}
	return out, skipped, srv
}

// A name alone (or an unknown version) does not authorize server execution.
func messagesWebSearch(m map[string]any) (serverSearchTool, bool) {
	var tool serverSearchTool
	if m["type"] != "web_search_20250305" || m["name"] != webSearchToolName {
		return tool, false
	}
	tool.Name = webSearchToolName
	if v, present := m["max_uses"]; present {
		switch v.(type) {
		case json.Number, float64:
		default:
			return tool, false
		}
		n, err := strconv.Atoi(asString(v))
		if err != nil || n <= 0 {
			return tool, false
		}
		tool.MaxUses = n
		return tool, len(m) == 3
	}
	return tool, len(m) == 2
}

func toolLabel(m map[string]any) string {
	if n := asString(m["name"]); n != "" {
		return n
	}
	return asString(m["type"])
}

// tool_result 只能出现在真实用户补充之前；不能把工具内容移进 user。
func blocksToMessages(role string, blocks []any) []any {
	var calls, results, parts []any
	msg := map[string]any{"role": role, "content": ""}
	for _, b := range blocks {
		m, _ := b.(map[string]any)
		switch m["type"] {
		case "thinking":
			text, ok := m["thinking"].(string)
			if role != "assistant" || !ok || len(m) != 2 || len(parts)+len(calls) != 0 || msg["reasoning_content"] != nil {
				return nil
			}
			msg["reasoning_content"] = text
		case "tool_use":
			input, ok := m["input"].(map[string]any)
			if role != "assistant" || !ok || len(m) != 4 {
				return nil
			}
			args, err := json.Marshal(input)
			if err != nil {
				return nil
			}
			calls = append(calls, map[string]any{"id": m["id"], "type": "function", "function": map[string]any{"name": m["name"], "arguments": string(args)}})
		case "tool_result":
			if role != "user" || len(parts) > 0 || (len(m) != 3 && !(len(m) == 4 && m["is_error"] == false)) {
				return nil
			}
			text, ok := toolResultText(m["content"])
			if !ok {
				return nil
			}
			results = append(results, map[string]any{"role": "tool", "tool_call_id": m["tool_use_id"], "content": text})
		case "image":
			img := imagePart(m)
			if role != "user" || img == nil {
				return nil
			}
			parts = append(parts, img)
		case "text":
			if _, ok := m["text"].(string); !ok || len(calls) > 0 {
				return nil
			}
			parts = append(parts, m)
		default:
			return nil
		}
	}
	if len(parts)+len(calls) == 0 && msg["reasoning_content"] == nil {
		return results
	}
	if len(calls) > 0 {
		msg["tool_calls"] = calls
	}
	if len(parts) > 0 {
		msg["content"] = parts
		if part := parts[0].(map[string]any); len(parts) == 1 && len(part) == 2 && part["type"] == "text" {
			msg["content"] = part["text"]
		}
	}
	return append(results, msg)
}

func toolResultText(v any) (string, bool) {
	if text, ok := v.(string); ok {
		return text, true
	}
	blocks, ok := v.([]any)
	if !ok {
		return "", false
	}
	var buf strings.Builder
	for _, b := range blocks {
		m, _ := b.(map[string]any)
		text, ok := m["text"].(string)
		if !ok || m["type"] != "text" || len(m) != 2 {
			return "", false
		}
		buf.WriteString(text)
	}
	return buf.String(), true
}

func imagePart(m map[string]any) map[string]any {
	src, _ := m["source"].(map[string]any)
	var url string
	switch src["type"] {
	case "base64":
		media, _ := src["media_type"].(string)
		data, _ := src["data"].(string)
		if !strings.HasPrefix(media, "image/") || data == "" {
			return nil
		}
		url = "data:" + media + ";base64," + data
	case "url":
		url, _ = src["url"].(string)
		if url == "" {
			return nil
		}
	default:
		return nil
	}
	part := map[string]any{"type": "image_url", "image_url": map[string]any{"url": url}}
	if cc, ok := m["cache_control"]; ok {
		part["cache_control"] = cc
	}
	return part
}

func chatCompletionToMessage(obj map[string]any) map[string]any {
	return (&messagesWriter{}).completion(obj)
}

func (w *messagesWriter) completion(obj map[string]any) map[string]any {
	id, _ := obj["id"].(string)
	model, _ := obj["model"].(string)
	var msg map[string]any
	fr := ""
	if chs, ok := obj["choices"].([]any); ok && len(chs) > 0 {
		if c, ok := chs[0].(map[string]any); ok {
			msg, _ = c["message"].(map[string]any)
			fr, _ = c["finish_reason"].(string)
		}
	}
	content := []any{}
	if msg != nil {
		// 上游 reasoning_content 无 signature，作为 thinking 块下发（Claude Code 展示用）；
		// 客户端回传时映射回原 reasoning_content。
		rc, _ := msg["reasoning_content"].(string)
		// reasoning parser 偶发把整段 CoT 当正文下发（issue #194）：正文里的
		// <think:SUF>…</think:SUF> 归到同一个 thinking 块，别当正文发出去。
		inline, text := upstream.SplitThinkTags(messageText(msg["content"]))
		if rc != "" || inline != "" {
			content = append(content, map[string]any{"type": "thinking", "thinking": rc + inline})
		}
		if text != "" {
			content = append(content, map[string]any{"type": "text", "text": text})
		}
		if refusal, _ := msg["refusal"].(string); refusal != "" {
			content = append(content, map[string]any{"type": "text", "text": refusal})
			if fr == "stop" {
				fr = "content_filter"
			}
		}
		if anthropicStop(fr) == "tool_use" {
			tcs, _ := msg["tool_calls"].([]any)
			if !w.allowCalls(len(tcs)) {
				return nil
			}
			ids := make(map[string]bool)
			for _, tci := range tcs {
				tc, _ := tci.(map[string]any)
				fn, _ := tc["function"].(map[string]any)
				id, _ := tc["id"].(string)
				name, _ := fn["name"].(string)
				input := parseToolInput(fn["arguments"])
				if !validMessageCall(ids, id, name, input) || (tc["type"] != nil && tc["type"] != "function") {
					return nil
				}
				content = append(content, map[string]any{"type": "tool_use", "id": id, "name": name, "input": input})
			}
		} else if len(anySlice(msg["tool_calls"])) > 0 && anthropicStop(fr) == "end_turn" {
			return nil
		}
	}
	return map[string]any{
		"id":            msgID(id),
		"type":          "message",
		"role":          "assistant",
		"model":         model,
		"content":       content,
		"stop_reason":   anthropicStop(fr),
		"stop_sequence": nil,
		"usage":         anthropicUsage(obj["usage"]),
	}
}

func messageText(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return asContentString(v)
}

func validMessageCall(ids map[string]bool, id, name string, input map[string]any) bool {
	if strings.TrimSpace(id) == "" || ids[id] || strings.TrimSpace(name) == "" || input == nil {
		return false
	}
	ids[id] = true
	return true
}

func parseToolInput(v any) map[string]any {
	switch t := v.(type) {
	case nil:
		return map[string]any{}
	case map[string]any:
		return t
	case string:
		if t == "" {
			return map[string]any{}
		}
		var parsed map[string]any
		dec := json.NewDecoder(strings.NewReader(t))
		dec.UseNumber()
		if dec.Decode(&parsed) != nil || strings.TrimSpace(t[dec.InputOffset():]) != "" {
			return nil
		}
		return parsed
	default:
		return nil
	}
}

func anthropicStop(fr string) string {
	switch fr {
	case "length", "max_tokens":
		return "max_tokens"
	case "tool_calls", "function_call":
		return "tool_use"
	case "content_filter":
		return "refusal"
	default:
		return "end_turn"
	}
}

func anthropicUsage(v any) map[string]any {
	out := map[string]any{"input_tokens": 0, "output_tokens": 0}
	u, _ := v.(map[string]any)
	if u == nil {
		return out
	}
	if n, ok := u["prompt_tokens"]; ok {
		out["input_tokens"] = n
	}
	if n, ok := u["completion_tokens"]; ok {
		out["output_tokens"] = n
	}
	// ponytail: 上游的 cache_read_/cache_creation_input_tokens 恒 0，真实命中数在
	// prompt_cache_hit_tokens（prompt_tokens_details.cached_tokens 同值）。不映射
	// 的话 Claude 系客户端一律显示缓存读取 0。
	if n, ok := u["prompt_cache_hit_tokens"]; ok {
		out["cache_read_input_tokens"] = n
	}
	if n, ok := u["prompt_cache_write_tokens"]; ok {
		out["cache_creation_input_tokens"] = n
	}
	// Claude 口径：input_tokens 不含缓存读/写（单独字段计）。上游 prompt_tokens 是
	// 全量，不减的话 Claude Code 的上下文占用会被缓存量虚抬（relaykit 同款语义）。
	sub := asNum(u["prompt_cache_hit_tokens"]) + asNum(u["prompt_cache_write_tokens"])
	if sub > 0 {
		in := asNum(out["input_tokens"]) - sub
		if in < 0 {
			in = 0
		}
		out["input_tokens"] = in
	}
	return out
}

func asNum(v any) float64 {
	if n, ok := v.(json.Number); ok {
		f, _ := n.Float64()
		return f
	}
	f, _ := v.(float64)
	return f
}

func msgID(id string) string {
	if id == "" {
		id = "wb2api"
	}
	if strings.HasPrefix(id, "msg_") {
		return id
	}
	return "msg_" + id
}

func anthropicErrType(status int) string {
	switch status {
	case http.StatusBadRequest, http.StatusUnprocessableEntity, http.StatusRequestEntityTooLarge:
		return "invalid_request_error"
	case http.StatusUnauthorized:
		return "authentication_error"
	case http.StatusForbidden:
		return "permission_error"
	case http.StatusNotFound:
		return "not_found_error"
	case http.StatusTooManyRequests:
		return "rate_limit_error"
	case http.StatusServiceUnavailable, 529:
		return "overloaded_error"
	default:
		return "api_error"
	}
}

func anthropicErrorBody(status int, obj map[string]any) []byte {
	msg := "upstream error"
	if e, ok := obj["error"].(map[string]any); ok {
		if m := asString(e["message"]); m != "" {
			msg = m
		}
	}
	raw, _ := json.Marshal(map[string]any{
		"type":  "error",
		"error": map[string]any{"type": anthropicErrType(status), "message": msg},
	})
	return raw
}

type messagesWriter struct {
	http.ResponseWriter
	delivery        protocolDelivery
	stream          bool
	noTools, serial bool
	status          int
	hdrSent         bool
	rest            []byte
	body            []byte
	// prelude 服务端工具块（server_tool_use / web_search_tool_result，见 searchtool.go）：
	// 只能在 message_start 之后、正文之前落地，且占用正文之前的内容块下标。
	prelude []any
	x       anthState
	tt      upstream.ThinkTag // 正文里漏出的 <think:SUF> 标签拆分（issue #194）
}

type anthState struct {
	started, failed, done bool
	refused               bool
	id, model, stop       string
	thinkOpen             bool
	thinkIdx              int
	textOpen              bool
	textIdx, next         int
	tools                 map[int]*anthTool
	toolOrder             []int
	usage                 map[string]any
	fed                   bool // 已出过内容（thinking 或 text）
	full                  bool // 已收过整条 message，后续 delta 不再重复拼
}

type anthTool struct {
	id, name string
	args     []string
}

func (w *messagesWriter) Header() http.Header { return w.ResponseWriter.Header() }

func (w *messagesWriter) WriteHeader(code int) { w.status = code }

func (w *messagesWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *messagesWriter) Write(p []byte) (int, error) {
	if w.stream && strings.Contains(w.Header().Get("Content-Type"), "event-stream") {
		w.rest = append(w.rest, p...)
		for {
			i := bytes.Index(w.rest, []byte("\n\n"))
			if i < 0 {
				break
			}
			frame := string(bytes.TrimSpace(w.rest[:i]))
			w.rest = w.rest[i+2:]
			if err := w.handleFrame(frame); err != nil {
				return len(p), err
			}
		}
		return len(p), nil
	}
	w.body = append(w.body, p...)
	return len(p), nil
}

func (w *messagesWriter) finish() {
	if w.stream {
		if strings.Contains(w.Header().Get("Content-Type"), "event-stream") || w.hdrSent {
			if !w.x.done {
				if w.x.stop == "" {
					_ = w.emitError("missing upstream terminal", "api_error")
					return
				}
				_ = w.closeAndStop()
			}
			return
		}
		_ = w.emitJSONError()
		return
	}
	w.flushJSON()
}

func (w *messagesWriter) flushJSON() {
	status := w.status
	if status == 0 {
		status = http.StatusOK
	}
	w.Header().Set("Content-Type", "application/json")
	if len(w.body) == 0 {
		w.ResponseWriter.WriteHeader(status)
		return
	}
	var obj map[string]any
	if json.Unmarshal(w.body, &obj) != nil {
		w.ResponseWriter.WriteHeader(status)
		_, _ = w.ResponseWriter.Write(w.body)
		return
	}
	if _, ok := obj["error"]; ok {
		w.ResponseWriter.WriteHeader(status)
		_, _ = protocolJSONWriter{w.ResponseWriter, &w.delivery, "error"}.Write(anthropicErrorBody(status, obj))
		return
	}
	msg := w.completion(obj)
	if msg == nil {
		writeAnthropicError(protocolJSONWriter{w.ResponseWriter, &w.delivery, "error"}, http.StatusBadGateway, "api_error", "invalid upstream tool calls")
		return
	}
	if len(w.prelude) > 0 {
		if c, ok := msg["content"].([]any); ok {
			msg["content"] = append(append([]any{}, w.prelude...), c...)
			w.prelude = nil
		}
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		w.ResponseWriter.WriteHeader(status)
		_, _ = w.ResponseWriter.Write(w.body)
		return
	}
	w.ResponseWriter.WriteHeader(status)
	_, _ = protocolJSONWriter{w.ResponseWriter, &w.delivery, asString(msg["stop_reason"])}.Write(raw)
}

func (w *messagesWriter) allowCalls(n int) bool { return !w.noTools && n > 0 && (!w.serial || n == 1) }

func (w *messagesWriter) emitJSONError() error {
	var obj map[string]any
	_ = json.Unmarshal(w.body, &obj)
	msg := "upstream error"
	if e, ok := obj["error"].(map[string]any); ok {
		if m := asString(e["message"]); m != "" {
			msg = m
		}
	}
	status := w.status
	if status == 0 {
		status = http.StatusInternalServerError
	}
	return w.emitError(msg, anthropicErrType(status))
}

func (w *messagesWriter) handleFrame(frame string) error {
	if w.x.failed || w.x.done {
		return nil
	}
	if strings.HasPrefix(frame, "data: [DONE]") {
		return w.closeAndStop()
	}
	payload, ok := strings.CutPrefix(frame, "data: ")
	if !ok {
		return nil
	}
	var obj map[string]any
	if json.Unmarshal([]byte(payload), &obj) != nil {
		return w.emitError("invalid upstream frame", "api_error")
	}
	if errObj, ok := obj["error"]; ok {
		msg := "upstream error"
		if e, ok := errObj.(map[string]any); ok {
			if m := asString(e["message"]); m != "" {
				msg = m
			}
		}
		return w.emitError(msg, "api_error")
	}
	return w.handleChunk(obj)
}

func (w *messagesWriter) handleChunk(obj map[string]any) error {
	if err := w.ensureStart(obj); err != nil {
		return err
	}
	if u, ok := obj["usage"].(map[string]any); ok {
		w.x.usage = u
	}
	chs, _ := obj["choices"].([]any)
	if len(chs) == 0 {
		return nil
	}
	c, _ := chs[0].(map[string]any)
	if c == nil {
		return nil
	}
	// 一帧里的内容字段：delta（流式分片）与 message（上游整条下发）同构，
	// 与 upstream/sse.go 的 mergeMessageFields 对齐。此前只认 delta，message
	// 整帧被丢——上游一旦用非 delta 形态，正文与思考会一起消失（issue #194）。
	emitFields := func(d map[string]any) error {
		// 上游 reasoning_content → 无签名 thinking 块。
		if rc, ok := d["reasoning_content"].(string); ok && rc != "" {
			if err := w.emitThinking(rc); err != nil {
				return err
			}
		}
		if s, ok := d["content"].(string); ok && s != "" {
			// upstream 的 reasoning parser 偶发把整段 CoT 当正文下发（usage 里
			// reasoning_tokens=0，正文首尾带 <think:SUF>）。拆开后控制 token
			// 不进 text_delta，见 upstream.ThinkTag。
			think, body := w.tt.Feed(s)
			if err := w.emitThinking(think); err != nil {
				return err
			}
			if err := w.emitText(body); err != nil {
				return err
			}
		}
		if refusal, _ := d["refusal"].(string); refusal != "" {
			w.x.refused = true
			if err := w.emitText(refusal); err != nil {
				return err
			}
		}
		if tcs, ok := d["tool_calls"].([]any); ok && len(tcs) > 0 {
			return w.onTools(tcs)
		}
		return nil
	}
	// message 是整条下发，优先认；认过之后同请求的 delta 不再重复拼
	// （与 sse.go 的 gotAnyContent latch 同一口径）。
	if msg, ok := c["message"].(map[string]any); ok && !w.x.fed && !w.x.full {
		w.x.full = true
		if err := emitFields(msg); err != nil {
			return err
		}
	} else if !w.x.full {
		if d, _ := c["delta"].(map[string]any); d != nil {
			if err := emitFields(d); err != nil {
				return err
			}
		}
	}
	if fr, ok := c["finish_reason"].(string); ok && fr != "" {
		if w.x.stop != "" && w.x.stop != fr {
			return w.emitError("conflicting upstream terminals", "api_error")
		}
		w.x.stop = fr
	}
	return nil
}

func (w *messagesWriter) ensureStart(obj map[string]any) error {
	if w.x.started {
		return nil
	}
	w.x.started = true
	if obj != nil {
		w.x.id, _ = obj["id"].(string)
		w.x.model, _ = obj["model"].(string)
	}
	// ponytail: usage 在最后一帧才到，message_start 的 input_tokens 固定 0；真实数在 message_delta。
	err := w.emit("message_start", map[string]any{
		"message": map[string]any{
			"id":            msgID(w.x.id),
			"type":          "message",
			"role":          "assistant",
			"content":       []any{},
			"model":         w.x.model,
			"stop_reason":   nil,
			"stop_sequence": nil,
			"usage":         map[string]any{"input_tokens": 0, "output_tokens": 0},
		},
	})
	if err != nil {
		return err
	}
	return w.emitPrelude()
}

// emitPrelude 落地服务端工具块：每次都自带 start+stop（input/结果已是完整的，无需 delta 帧），
// 各自占用一个内容块下标。只发一次（发完清空）。
func (w *messagesWriter) emitPrelude() error {
	for _, block := range w.prelude {
		idx := w.x.next
		w.x.next++
		if err := w.emit("content_block_start", map[string]any{"index": idx, "content_block": block}); err != nil {
			return err
		}
		if err := w.emit("content_block_stop", map[string]any{"index": idx}); err != nil {
			return err
		}
	}
	w.prelude = nil
	return nil
}

func (w *messagesWriter) emitThinking(s string) error {
	if s == "" {
		return nil
	}
	if err := w.ensureThinking(); err != nil {
		return err
	}
	w.x.fed = true
	return w.emit("content_block_delta", map[string]any{
		"index": w.x.thinkIdx,
		"delta": map[string]any{"type": "thinking_delta", "thinking": s},
	})
}

func (w *messagesWriter) emitText(s string) error {
	if s == "" {
		return nil
	}
	if err := w.ensureText(); err != nil {
		return err
	}
	w.x.fed = true
	return w.emit("content_block_delta", map[string]any{
		"index": w.x.textIdx,
		"delta": map[string]any{"type": "text_delta", "text": s},
	})
}

func (w *messagesWriter) ensureThinking() error {
	if w.x.thinkOpen {
		return nil
	}
	if w.x.textOpen {
		if err := w.emit("content_block_stop", map[string]any{"index": w.x.textIdx}); err != nil {
			return err
		}
		w.x.textOpen = false
	}
	w.x.thinkIdx = w.x.next
	w.x.next++
	w.x.thinkOpen = true
	return w.emit("content_block_start", map[string]any{
		"index":         w.x.thinkIdx,
		"content_block": map[string]any{"type": "thinking", "thinking": ""},
	})
}

func (w *messagesWriter) closeThinking() error {
	if !w.x.thinkOpen {
		return nil
	}
	w.x.thinkOpen = false
	return w.emit("content_block_stop", map[string]any{"index": w.x.thinkIdx})
}

func (w *messagesWriter) ensureText() error {
	if err := w.closeThinking(); err != nil {
		return err
	}
	if w.x.textOpen {
		return nil
	}
	w.x.textIdx = w.x.next
	w.x.next++
	w.x.textOpen = true
	return w.emit("content_block_start", map[string]any{
		"index":         w.x.textIdx,
		"content_block": map[string]any{"type": "text", "text": ""},
	})
}

func (w *messagesWriter) onTools(tcs []any) error {
	if w.x.stop != "" {
		return w.emitError("tool fragment after terminal", "api_error")
	}
	if w.x.tools == nil {
		w.x.tools = map[int]*anthTool{}
	}
	w.x.fed = true
	for i, tci := range tcs {
		tc, _ := tci.(map[string]any)
		if tc == nil || (tc["type"] != nil && tc["type"] != "function") {
			return w.emitError("invalid tool fragment", "api_error")
		}
		idx := i
		if raw, present := tc["index"]; present {
			v, ok := raw.(float64)
			if !ok || int(v) < 0 || float64(int(v)) != v {
				return w.emitError("invalid tool index", "api_error")
			}
			idx = int(v)
		}
		acc, ok := w.x.tools[idx]
		if !ok {
			acc = &anthTool{}
			w.x.tools[idx] = acc
			w.x.toolOrder = append(w.x.toolOrder, idx)
		}
		fn, _ := tc["function"].(map[string]any)
		id, _ := tc["id"].(string)
		name, _ := fn["name"].(string)
		args, ok := fn["arguments"].(string)
		if (!ok && fn["arguments"] != nil) || (id != "" && acc.id != "" && id != acc.id) || (name != "" && acc.name != "" && name != acc.name) {
			return w.emitError("invalid tool fragment", "api_error")
		}
		if id != "" {
			acc.id = id
		}
		if args != "" {
			acc.args = append(acc.args, args)
		}
		if name != "" && acc.name == "" {
			acc.name = name
			if len(acc.args) > 1 {
				acc.args = []string{strings.Join(acc.args, "")}
			}
		}
	}
	return nil
}

// Validate the entire batch before opening even the first executable block.
func (w *messagesWriter) validTools() bool {
	if !w.allowCalls(len(w.x.tools)) {
		return false
	}
	ids := make(map[string]bool)
	for _, idx := range w.x.toolOrder {
		acc := w.x.tools[idx]
		if !validMessageCall(ids, acc.id, acc.name, parseToolInput(strings.Join(acc.args, ""))) {
			return false
		}
	}
	return true
}

func (w *messagesWriter) emitTools() error {
	slices.Sort(w.x.toolOrder)
	for _, idx := range w.x.toolOrder {
		acc := w.x.tools[idx]
		block := w.x.next
		w.x.next++
		if err := w.emit("content_block_start", map[string]any{
			"index":         block,
			"content_block": map[string]any{"type": "tool_use", "id": acc.id, "name": acc.name, "input": map[string]any{}},
		}); err != nil {
			return err
		}
		for _, args := range acc.args {
			if err := w.emit("content_block_delta", map[string]any{
				"index": block,
				"delta": map[string]any{"type": "input_json_delta", "partial_json": args},
			}); err != nil {
				return err
			}
		}
		if err := w.emit("content_block_stop", map[string]any{"index": block}); err != nil {
			return err
		}
	}
	return nil
}

func (w *messagesWriter) closeAndStop() error {
	if w.x.done || w.x.failed {
		return nil
	}
	stop := anthropicStop(w.x.stop)
	if w.x.refused && stop == "end_turn" {
		stop = "refusal"
	}
	if (stop == "tool_use" && !w.validTools()) || (stop == "end_turn" && len(w.x.tools) > 0) {
		return w.emitError("invalid upstream tool calls", "api_error")
	}
	w.x.done = true
	if !w.x.started {
		if err := w.ensureStart(nil); err != nil {
			return err
		}
	}
	// 拆分器里可能还压着半个标签，收尾前吐完，否则末尾几个字符会丢。
	if think, body := w.tt.Flush(); think != "" || body != "" {
		if err := w.emitThinking(think); err != nil {
			return err
		}
		if err := w.emitText(body); err != nil {
			return err
		}
	}
	if err := w.closeThinking(); err != nil {
		return err
	}
	if w.x.textOpen {
		if err := w.emit("content_block_stop", map[string]any{"index": w.x.textIdx}); err != nil {
			return err
		}
		w.x.textOpen = false
	}
	if stop == "tool_use" {
		if err := w.emitTools(); err != nil {
			return err
		}
	}
	if err := w.emit("message_delta", map[string]any{
		"delta": map[string]any{"stop_reason": stop, "stop_sequence": nil},
		"usage": anthropicUsage(w.x.usage),
	}); err != nil {
		return err
	}
	if err := w.emit("message_stop", map[string]any{}); err != nil {
		return err
	}
	w.delivery.finish = stop
	return nil
}

func (w *messagesWriter) emitError(msg, typ string) error {
	if w.x.failed || w.x.done {
		return nil
	}
	w.x.failed = true
	w.x.done = true
	if err := w.emit("error", map[string]any{
		"error": map[string]any{"type": typ, "message": msg},
	}); err != nil {
		return err
	}
	w.delivery.finish = "error"
	return nil
}

func (w *messagesWriter) emit(event string, payload map[string]any) error {
	if payload == nil {
		payload = map[string]any{}
	}
	payload["type"] = event
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if !w.hdrSent {
		h := w.Header()
		h.Set("Content-Type", "text/event-stream")
		h.Set("Cache-Control", "no-cache")
		h.Set("Connection", "keep-alive")
		// ponytail: 不显式 WriteHeader——下面的 io.WriteString 会隐式提交 200
		//（Flush 先提交时显式调用会变成 superfluous 警告，同 responses.go emit）。
		w.hdrSent = true
		w.status = http.StatusOK
	}
	frame := "event: " + event + "\ndata: " + string(raw) + "\n\n"
	if n, err := io.WriteString(w.ResponseWriter, frame); err != nil {
		return err
	} else if n != len(frame) {
		return io.ErrShortWrite
	}
	w.Flush()
	return nil
}
