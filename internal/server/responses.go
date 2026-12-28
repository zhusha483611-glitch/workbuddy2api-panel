// responses.go Codex Responses 入站适配：POST /v1/responses ↔ 现有 chatCompletions。
// 有状态一条线（store / previous_response_id / GET,DELETE /v1/responses/{id} /
// cancel / input_items）的语义见本文件 responses_store 段落：只有显式 store=true
// （或续链未指定 store=false）才落库，进程内 TTL 表，重启即丢、不跨副本。
// 默认 Codex「每轮带全量 input」形态不落库，行为与以前一致。
// 事件语义对齐 relaykit（new-api 拆出的协议转换模块，AGPL 仅作行为参考，未拷代码）：
// 推理走 reasoning_summary_* 事件族、截断如实报 response.incomplete、每事件带 sequence_number。
package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/misakano7545/workbuddy2api-panel/internal/debugcap"
	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
	"github.com/misakano7545/workbuddy2api-panel/internal/reqlog"
	"github.com/misakano7545/workbuddy2api-panel/internal/upstream"
)

// responsesWebsocketUnsupported 回应 Codex 的 WS 升级探测（GET /v1/responses）。
// 426 是客户端**立刻且粘性**回落 HTTPS 的信号：Codex 的 websocket_fallback 用例确认
// 见到 426 只握手 1 次就转 POST，否则要空转 max_retries 次（日志里的「Reconnecting… n/5」）。
// 本网关不保存 previous_response_id / 连接内状态，WS 复用无从谈起。
func (h *Handler) responsesWebsocketUnsupported(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Upgrade", "websocket")
	http.Error(w, "websocket transport unsupported; use POST /v1/responses (set supports_websockets = false)", http.StatusUpgradeRequired)
}

// Record after serveChat installs the stat and the adapter finishes writing.
// An empty finish clears any intermediate Chat terminal on disconnect.
type protocolDelivery struct {
	stat   *chatStat
	finish string
}

func (d *protocolDelivery) record() {
	s := d.stat
	if s == nil {
		return
	}
	s.setReturnedFinish(d.finish)
	switch d.finish {
	case "", "cancelled":
		s.setVisibleTokens(nil)
		s.status, s.outcome = 499, reqlog.OutcomeInterrupted
	case "error", "failed":
		s.setVisibleTokens(nil)
		if s.outcome == reqlog.OutcomeSuccess {
			s.outcome = reqlog.OutcomeStreamError
		}
	}
	s.done()
}

func flushProtocol(w http.ResponseWriter) error {
	// The logging observer's Flush masks the underlying FlushError.
	if obs, ok := w.(*responseObserver); ok {
		w = obs.Unwrap()
	}
	err := http.NewResponseController(w).Flush()
	if errors.Is(err, http.ErrNotSupported) {
		return nil // Preserve writers without streaming support.
	}
	return err
}

// Shared write*Error helpers discard Write errors, so observe the JSON write itself.
type protocolJSONWriter struct {
	http.ResponseWriter
	delivery *protocolDelivery
	finish   string
}

func (w protocolJSONWriter) WriteHeader(status int) {
	// 同步适配可能把已缓冲的 Chat 200 改成协议错误（如只有推理、没有正文）。
	if s := w.delivery.stat; s != nil && status >= 400 {
		s.status, s.outcome = status, reqlog.OutcomeHTTPError
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w protocolJSONWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	if err == nil && n == len(p) && n > 0 {
		w.delivery.finish = w.finish
	}
	return n, err
}

func (h *Handler) responses(w http.ResponseWriter, r *http.Request) {
	body, berr := h.readBody(w, r)
	if berr != nil {
		h.writeBodyError(w, berr, false)
		return
	}
	// store / previous_response_id 在转 Chat 之前处理：链式请求要把历史展开进 input，
	// 否则 responsesToChat 会把 previous_response_id 丢掉，模型只看到最后一轮。
	st, serr := parseResponsesState(body)
	if serr != nil {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request", serr.Error())
		return
	}
	if st.prevID != "" {
		expanded, xerr := h.expandPreviousResponse(st, body)
		if xerr != nil {
			writeResponsesStateError(w, xerr)
			return
		}
		body = expanded
	}
	chat, meta, srv, err := responsesToChat(body)
	if err != nil {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	policy := chatBehavior(r.Context()).Policy
	if len(srv) > 0 && !policy.Allows(livecfg.HostedSearch) || meta.imageTool && !policy.Allows(livecfg.HostedImage) {
		writeOpenAIError(w, 400, "invalid_request", "hosted tool is not authorized")
		return
	}
	// stream 标志在增强前后不变（增强只追加 messages），先建回程写入器：下面的积分闸
	// 要和 chatCompletions 里的拒绝走同一条回程（流式请求的拒绝也折成 response.failed）。
	var peek struct {
		Stream bool `json:"stream"`
	}
	_ = json.Unmarshal(chat, &peek)
	rw := &responsesWriter{ResponseWriter: w, stream: peek.Stream, meta: meta, state: st, store: h.respStore,
		allowReasoningOnly: bodyDeclaresUserDeliveryTool(chat)}
	defer rw.delivery.record()
	defer rw.finish()
	ctx := r.Context()
	// 有状态请求先登记在途档案：cancel 要在上游第一个 chunk 到达前就生效（此时还没有
	// 任何上游 id），回程成品在 emitCompleted / flushJSON 里补齐。
	if st.enabled {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		h.respStore.begin(&storedResponse{
			id:     st.id,
			prevID: st.prevID,
			model:  st.model,
			input:  st.input,
			cancel: cancel,
		}) // 返回值忽略：超限时 begin 自己打 WARN，本轮照常跑
	}
	var augment hostedAugment
	if len(srv) > 0 || meta.imageTool {
		augment = func(ctx context.Context, body []byte, realm string) (hostedResult, error) {
			var result hostedResult
			var err error
			if len(srv) > 0 {
				result, err = h.searchAugment(ctx, body, realm, srv[0])
			} else {
				result, err = h.imageAugment(ctx, body, realm)
			}
			if ctx.Err() != nil {
				rw.abort(499)
				return hostedResult{}, ctx.Err()
			}
			if err != nil {
				return hostedResult{}, err
			}
			rw.probeAnswer = result.answer != nil
			if result.body != nil {
				if st.enabled {
					// Only the actual assistant/tool suffix is replayable. Public receipt items are inert.
					var before, after struct {
						Messages []json.RawMessage `json:"messages"`
					}
					if json.Unmarshal(body, &before) != nil || json.Unmarshal(result.body, &after) != nil || len(after.Messages) <= len(before.Messages) {
						return hostedResult{}, errors.New("missing hosted tool history")
					}
					for _, raw := range after.Messages[len(before.Messages):] {
						meta.hostedHistory = append(meta.hostedHistory, raw)
					}
				}
				meta.preItems = result.items
				if len(srv) > 0 {
					meta.preItems = responsesSearchItems(result.items)
				}
			}
			return result, nil
		}
	}
	if ctx.Err() != nil {
		rw.abort(499)
		return
	}
	r2 := r.Clone(ctx)
	r2.Body = io.NopCloser(bytes.NewReader(chat))
	r2.ContentLength = int64(len(chat))
	h.serveChat(rw, r2, augment)
	if ctx.Err() != nil && rw.delivery.finish == "" && !rw.cancelled() {
		rw.aborted = true
		rw.discardRecord()
	}
}

func responsesSearchItems(blocks []any) []any {
	var items []any
	for i := 0; i+1 < len(blocks); i += 2 {
		call := blocks[i].(map[string]any)
		result := blocks[i+1].(map[string]any)
		query := call["input"].(map[string]any)["query"]
		action := map[string]any{"type": "search", "query": query}
		status := "failed"
		if hits, ok := result["content"].([]any); ok {
			status = "completed"
			sources := make([]any, 0, len(hits))
			for _, hit := range hits {
				sources = append(sources, map[string]any{"type": "url", "url": hit.(map[string]any)["url"]})
			}
			action["sources"] = sources
		}
		items = append(items, map[string]any{"type": "web_search_call", "id": call["id"], "status": status, "action": action})
	}
	return items
}

func decodeRequestObject(src []byte, obj *map[string]any) error {
	dec := json.NewDecoder(bytes.NewReader(src))
	dec.UseNumber()
	if err := dec.Decode(obj); err != nil {
		return err
	}
	if dec.Decode(new(any)) != io.EOF {
		return errors.New("invalid trailing JSON")
	}
	return nil
}

func responsesToChat(src []byte) ([]byte, *responsesMeta, []serverSearchTool, error) {
	var obj map[string]any
	if err := decodeRequestObject(src, &obj); err != nil {
		return nil, nil, nil, err
	}
	out := map[string]any{}
	meta := &responsesMeta{names: make(map[[2]string]string), forbidden: toolsForbidden(obj["tool_choice"])}
	for _, k := range []string{
		"model", "stream", "tool_choice", "max_tokens", "max_output_tokens",
		"max_completion_tokens", "temperature", "top_p", "user", "n", "stop",
		"metadata", "stream_options", "parallel_tool_calls",
		// ponytail: Codex 客户端按会话发 prompt_cache_key；丢掉就只能靠内容派生会话键。
		"prompt_cache_key", "reasoning_summary", "thinking", "response_format", "reasoning_effort",
	} {
		if v, ok := obj[k]; ok {
			out[k] = v
		}
	}
	if obj["reasoning"] != nil {
		r, ok := obj["reasoning"].(map[string]any)
		if !ok {
			return nil, nil, nil, errors.New("reasoning must be an object")
		}
		for k, v := range r {
			key := "reasoning_" + k
			s, ok := v.(string)
			if !ok || (k != "effort" && k != "summary") || (out[key] != nil && out[key] != s) {
				return nil, nil, nil, errors.New("unsupported or conflicting reasoning option")
			}
			out[key] = s
		}
	}
	if obj["text"] != nil {
		text, ok := obj["text"].(map[string]any)
		if !ok {
			return nil, nil, nil, errors.New("text must be an object")
		}
		for k, v := range text {
			switch k {
			case "verbosity":
				out["verbosity"] = v
			case "format":
				format, ok := v.(map[string]any)
				if !ok || out["response_format"] != nil {
					return nil, nil, nil, errors.New("invalid text.format")
				}
				if format["type"] == "json_schema" {
					delete(format, "type")
					out["response_format"] = map[string]any{"type": "json_schema", "json_schema": format}
				} else {
					out["response_format"] = format
				}
			default:
				return nil, nil, nil, errors.New("unsupported text option")
			}
		}
	}
	var srv []serverSearchTool
	if tools, ok := obj["tools"].([]any); ok {
		chatTools, custom, nsMap, alias := convertTools(tools)
		if chatTools == nil {
			return nil, nil, nil, errors.New("invalid tool or namespace")
		}
		// 托管 web_search / image_generation 由网关执行，不进上游 tools（见 splitHostedTools）。
		var image bool
		chatTools, srv, image = splitHostedTools(chatTools)
		if len(srv) > 0 || image {
			if len(tools) != 1 || len(chatTools) > 0 || obj["functions"] != nil || obj["function_call"] != nil {
				return nil, nil, nil, errors.New("hosted tools cannot be combined")
			}
			tool := tools[0].(map[string]any)
			switch tool["type"] {
			case webSearchToolName, "web_search_preview", imageToolName:
			default:
				return nil, nil, nil, errors.New("unsupported hosted tool")
			}
			for key, v := range tool {
				if key == "type" {
					continue
				}
				n, err := strconv.Atoi(asString(v))
				_, num := v.(json.Number)
				if key != "max_uses" || image || !num || err != nil || n <= 0 || (n > webSearchMaxUses && !meta.forbidden) {
					return nil, nil, nil, errors.New("unsupported hosted tool option")
				}
				srv[0].MaxUses = n
			}
			if obj["max_tool_calls"] != nil {
				return nil, nil, nil, errors.New("unsupported hosted max_tool_calls")
			}
			if meta.forbidden {
				srv = nil
				image = false
			} else if choice := obj["tool_choice"]; choice != nil && choice != "auto" {
				c, _ := choice.(map[string]any)
				if len(c) != 1 || c["type"] != "auto" {
					return nil, nil, nil, errors.New("hosted tool requires automatic selection")
				}
				out["tool_choice"] = "auto"
			}
		}
		meta.imageTool = image
		if len(chatTools) > 0 {
			out["tools"] = chatTools
		}
		meta.customTools, meta.nsMap, meta.alias = custom, nsMap, alias
		meta.toolsDeclared = len(chatTools)
		for _, raw := range chatTools {
			t, _ := raw.(map[string]any)
			fn, _ := t["function"].(map[string]any)
			flat, _ := fn["name"].(string)
			orig := alias[flat]
			if orig == "" {
				orig = flat
			}
			key := [2]string{orig, nsMap[flat]}
			if t["type"] != "function" || flat == "" || meta.names[key] != "" {
				return nil, nil, nil, errors.New("unsupported or duplicate tool")
			}
			meta.names[key] = flat
		}
	} else if obj["tools"] != nil {
		return nil, nil, nil, errors.New("tools must be an array")
	}
	// tool_choice 也要与出站工具名对齐：重名改名过的工具，客户端仍按原名点名。
	if v, ok := out["tool_choice"]; ok {
		meta.toolChoiceSet = true
		out["tool_choice"] = meta.flatToolChoice(v)
		if v != nil && out["tool_choice"] == nil {
			return nil, nil, nil, errors.New("invalid or ambiguous tool_choice")
		}
		switch c := out["tool_choice"].(type) {
		case string:
			if c != "auto" && c != "required" && !meta.forbidden {
				meta.selected = c
			}
		case map[string]any:
			meta.selected, _ = c["name"].(string)
		}
	}
	msgs := []any{}
	if inst, ok := obj["instructions"].(string); ok && inst != "" {
		msgs = append(msgs, map[string]any{"role": "system", "content": inst})
	} else if !ok && obj["instructions"] != nil {
		return nil, nil, nil, errors.New("instructions must be a string")
	}
	switch in := obj["input"].(type) {
	case string:
		if in != "" {
			msgs = append(msgs, map[string]any{"role": "user", "content": in})
		}
	case []any:
		converted := convertInputItems(in, meta)
		if converted == nil || !upstream.ValidChatHistory(converted) {
			return nil, nil, nil, errors.New("input item cannot be represented without losing content or changing its role")
		}
		msgs = append(msgs, converted...)
	default:
		return nil, nil, nil, errors.New("input must be a string or an array")
	}
	out["messages"] = msgs
	b, err := json.Marshal(out)
	if err != nil {
		return nil, nil, nil, err
	}
	return b, meta, srv, nil
}

// splitHostedTools 分离 Responses 的托管工具（web_search / image_generation），返回
// 留在上游 tools 里的部分。
//
// Codex 开 tools.web_search 时声明的是托管工具 {"type":"web_search"}（或
// web_search_preview 变体），没有 name/parameters。上游收下不报错（实测 200）但也
// 不会执行——留着就是空转；本网关有执行器（searchtool.go），故摘出来自己跑，
// 由 searchAugment 拼一份 function 声明送给模型。其余托管类型（code_interpreter 等）
// 原样保留：上游对未知 type 不报错，改它没有证据支撑。
func splitHostedTools(tools []any) ([]any, []serverSearchTool, bool) {
	kept := make([]any, 0, len(tools))
	var srv []serverSearchTool
	var imageTool bool
	for _, t := range tools {
		m, ok := t.(map[string]any)
		if !ok || asString(m["name"]) != "" {
			kept = append(kept, t)
			continue
		}
		typ := asString(m["type"])
		switch {
		case strings.HasPrefix(typ, webSearchToolName):
			srv = append(srv, serverSearchTool{Name: webSearchToolName, MaxUses: int(asNum(m["max_uses"]))})
		case strings.HasPrefix(typ, imageToolName):
			imageTool = true
		default:
			kept = append(kept, t)
		}
	}
	return kept, srv, imageTool
}

// responsesMeta 请求阶段提取、回程需要的工具语义（PR #109 的两条 Codex 协议细节）：
//   - customTools：客户端声明为 custom(freeform) 的工具名（如 Codex 的 apply_patch）。
//     上游没有 freeform 概念，只能降级成单 input 参数的 function 送上去，回程再还原
//     成 custom_tool_call —— 否则模型把载荷当普通文本吐出来，客户端永远收不到工具调用。
//   - nsMap：扁平工具名 -> namespace（新版 Codex App 用 namespace 声明 MCP/插件工具组）。
//     客户端是按 (name, namespace) 二元组派发执行器的，回程必须补回 namespace。
type responsesMeta struct {
	names         map[[2]string]string // (client name, namespace) -> wire name
	hostedHistory []any
	forbidden     bool
	selected      string
	customTools   map[string]bool
	nsMap         map[string]string
	// imageTool 客户端声明了托管 image_generation：回程要补 image_generation_call 输出项。
	imageTool bool
	// preItems 网关侧已执行完的托管工具产出（image_generation_call），按序排在 output 最前。
	preItems []any
	// toolsDeclared 出站声明的工具数（取证用：判断「声明了工具却零调用」的形态）。
	toolsDeclared int
	// toolChoiceSet 客户端是否显式带了 tool_choice（取证用：none 会让网关删掉 tools）。
	toolChoiceSet bool
	// alias 出站扁平名 -> 客户端原名（只对重名改名过的有值）。
	// namespace 组内（或与顶层）重名时子工具被改成稳定后缀名（read_file_2），回程必须
	// 还原成客户端声明的原名，否则客户端下一轮按自己声明的名字回传工具结果就匹配不上；
	// 出站方向（历史 function_call / tool_choice）则要反着映射成扁平名。
	alias map[string]string
}

func (m *responsesMeta) isCustom(name string) bool { return m != nil && m.customTools[name] }

// flatName 反向映射：客户端原名 -> 出站扁平名（没改名过就原样返回）。
// 重名改名过的工具，原名不唯一（顶层 read_file 与 codex_app.read_file 都叫 read_file），
// 顶层也是独立命名空间，不得回退到其他同名工具。
func (m *responsesMeta) flatName(orig, ns string) string {
	if m == nil {
		return orig
	}
	if flat := m.names[[2]string{orig, ns}]; flat != "" {
		return flat
	}
	if ns != "" || m.nsMap[orig] != "" || m.alias[orig] != "" {
		return ""
	}
	return orig
}

// fixupItem 回程修正工具项：把模型用的出站名还原成客户端原名、并补回 namespace。
// 必须在 output_item.added 就调用：客户端从 added 事件派发执行器，补到 done 已错过时机。
func (m *responsesMeta) fixupItem(item map[string]any) {
	if m == nil || item == nil {
		return
	}
	flat := m.wireName(asString(item["name"]))
	if flat == "" {
		return
	}
	ns := m.nsMap[flat]
	if orig, ok := m.alias[flat]; ok {
		flat = orig // 重名改名过的：还原客户端原名
	}
	item["name"] = flat
	// namespace 取映射值最权威（模型自己填的那份它并不知道扁平名 → namespace 的关系）。
	if ns != "" {
		item["namespace"] = ns
	}
}

// Exact declared names take priority over prefixed spellings. Never guess across namespaces.
func (m *responsesMeta) wireName(name string) string {
	if m == nil || m.names[[2]string{name, ""}] == name || m.nsMap[name] != "" || m.alias[name] != "" {
		return name
	}
	match := ""
	for flat, ns := range m.nsMap {
		if name == ns+"::"+flat || name == ns+"__"+flat {
			if match != "" {
				return name
			}
			match = flat
		}
	}
	if match != "" {
		return match
	}
	return name
}

const (
	// namespaceMaxDepth namespace 嵌套展开上限（防深嵌套）。
	namespaceMaxDepth = 4
)

// expandNamespaceTools 把 namespace 工具组展开成扁平 function 列表。
// 返回 出站扁平名 -> namespace、出站扁平名 -> 客户端原名（只有重名改名过的才在表里）。
// 组内子工具常无 type 字段，按 function 处理。**重名不丢弃**：先到者保留原名，后到者
// 加稳定后缀（read_file_2）并登记还原映射 —— 丢弃等于客户端声明的工具静默消失。
func expandNamespaceTools(tools []any) ([]any, map[string]string, map[string]string) {
	flat := []any{}
	mapping := map[string]string{}
	alias := map[string]string{}
	seen := map[string]bool{}

	// uniq 取一个没被占用的出站名：占了就加 _2/_3…（顺序稳定，同输入同结果）。
	uniq := func(name string) string {
		if !seen[name] {
			seen[name] = true
			return name
		}
		for i := 2; ; i++ {
			cand := name + "_" + strconv.Itoa(i)
			if !seen[cand] {
				seen[cand] = true
				alias[cand] = name
				return cand
			}
		}
	}

	invalid := false
	var collect func(entry any, depth int, ns string)
	collect = func(entry any, depth int, ns string) {
		item, ok := entry.(map[string]any)
		if !ok || depth > namespaceMaxDepth || invalid {
			invalid = true
			return
		}
		etype := strings.ToLower(asString(item["type"]))
		if etype == "namespace" {
			subs, _ := item["tools"].([]any)
			if subs == nil {
				subs, _ = item["children"].([]any)
			}
			if subs == nil {
				subs, _ = item["functions"].([]any)
			}
			childNS, _ := item["name"].(string)
			if childNS == "" || len(subs) == 0 {
				invalid = true
				return
			}
			for _, sub := range subs {
				collect(sub, depth+1, childNS)
			}
			return
		}
		if ns != "" && etype != "" && etype != "function" && etype != "custom" {
			invalid = true
			return
		}
		if ns != "" && (etype == "" || etype == "function") {
			fn, _ := item["function"].(map[string]any)
			if fn == nil {
				fn = map[string]any{
					"name":        item["name"],
					"description": item["description"],
					"parameters":  firstNonNil(item["parameters"], item["input_schema"]),
				}
				if strict, ok := item["strict"]; ok {
					fn["strict"] = strict
				}
			}
			name, _ := fn["name"].(string)
			if name == "" || strings.TrimSpace(name) != name {
				invalid = true
				return
			}
			name = uniq(name)
			mapping[name] = ns
			params := fn["parameters"]
			if params == nil {
				params = map[string]any{"type": "object", "properties": map[string]any{}}
			}
			flatFn := map[string]any{
				"type":        "function",
				"name":        name,
				"description": asString(fn["description"]),
				"parameters":  params,
			}
			if s, ok := fn["strict"]; ok {
				flatFn["strict"] = s
			}
			flat = append(flat, flatFn)
			return
		}
		name := asString(item["name"])
		if name == "" {
			if fn, ok := item["function"].(map[string]any); ok {
				name = asString(fn["name"])
			}
		}
		if name != "" {
			out := uniq(name)
			if ns != "" {
				mapping[out] = ns
			}
			if out != name {
				setToolName(item, out) // 被重名挤出原名：改写出站名，回程按 alias 还原
			}
		}
		flat = append(flat, item)
	}

	for _, entry := range tools {
		collect(entry, 0, "")
	}
	if invalid {
		return nil, nil, nil
	}
	return flat, mapping, alias
}

// setToolName 改写出站工具名：兼容 {"type":"function","function":{...}} 与裸 function 两种形态。
func setToolName(item map[string]any, name string) {
	if fn, ok := item["function"].(map[string]any); ok {
		fn["name"] = name
		return
	}
	item["name"] = name
}

// downgradeCustomTool 把 custom(freeform) 工具降级成单 input 参数的 Chat function。
// 只返回 function 体（name/description/parameters），由调用方按本仓约定包一层
// {"type":"function","function":...}。
func downgradeCustomTool(tool map[string]any) map[string]any {
	return map[string]any{
		"name": tool["name"], "description": asString(tool["description"]),
		"parameters": map[string]any{
			"type": "object",
			"properties": map[string]any{
				"input": map[string]any{
					"type":        "string",
					"description": "Complete raw payload for this tool, verbatim.",
				},
			},
			"required": []any{"input"}, "additionalProperties": false,
		},
	}
}

// unwrapCustomInput 严格还原 freeform 载荷，返回 (载荷, 是否可信)。
//
// 只接受两种形态：`{"input": "<非空字符串>"}`（单键）与裸 JSON 字符串。其余
// （非法 JSON、多键、input 非字符串、空串）一律 ok=false —— custom 的载荷会被
// 客户端直接执行（apply_patch 就是打补丁），宁可让它看到失败，也不能把形态不明或
// 半截的内容当成可执行调用发出去。
func unwrapCustomInput(args string) (string, bool) {
	s := strings.TrimSpace(args)
	// Decode the sole key explicitly: Unmarshal into a map would accept duplicate inputs.
	if !json.Valid([]byte(s)) {
		return "", false
	}
	dec := json.NewDecoder(strings.NewReader(s))
	first, _ := dec.Token()
	if first == json.Delim('{') {
		key, _ := dec.Token()
		if key != "input" {
			return "", false
		}
		first, _ = dec.Token()
		if dec.More() {
			return "", false
		}
	}
	input, ok := first.(string)
	return input, ok && input != ""
}

// marshalCustomInput 把回传的 freeform 输入打包成 Chat 工具参数（与 downgrade 对称）。
func marshalCustomInput(v any) string {
	s, ok := v.(string)
	if !ok {
		if v == nil {
			s = ""
		} else if b, err := json.Marshal(v); err == nil {
			s = string(b)
		}
	}
	b, err := json.Marshal(map[string]any{"input": s})
	if err != nil {
		return "{}"
	}
	return string(b)
}

func firstNonNil(vals ...any) any {
	for _, v := range vals {
		if v != nil {
			return v
		}
	}
	return nil
}

// convertTools 把 Responses 工具定义转成上游 Chat 形态，并带出回程需要的语义
// （custom 工具名集合、出站名 -> namespace、出站名 -> 客户端原名）。
func convertTools(tools []any) ([]any, map[string]bool, map[string]string, map[string]string) {
	flat, nsMap, alias := expandNamespaceTools(tools)
	if flat == nil {
		return nil, nil, nil, nil
	}
	out := make([]any, 0, len(flat))
	custom := map[string]bool{}
	for _, t := range flat {
		m, ok := t.(map[string]any)
		if !ok {
			out = append(out, t)
			continue
		}
		if strings.EqualFold(asString(m["type"]), "custom") {
			// A grammar cannot be enforced by a string schema or a prose hint.
			if m["format"] != nil {
				format, _ := m["format"].(map[string]any)
				if len(format) != 1 || format["type"] != "text" {
					return nil, nil, nil, nil
				}
			}
			for key := range m {
				switch key {
				case "name", "type", "description", "format":
				default:
					return nil, nil, nil, nil
				}
			}
			n, _ := m["name"].(string)
			if n == "" {
				return nil, nil, nil, nil
			}
			custom[n] = true
			// 与下方普通 function 同款嵌套形状（上游只认 {"type","function"} 包裹）。
			out = append(out, map[string]any{"type": "function", "function": downgradeCustomTool(m)})
			continue
		}
		if _, ok := m["function"].(map[string]any); ok {
			out = append(out, m)
			continue
		}
		typ, _ := m["type"].(string)
		if typ == "" || typ == "function" {
			fn := map[string]any{}
			for _, k := range []string{"name", "description", "parameters", "strict"} {
				if v, ok := m[k]; ok {
					fn[k] = v
				}
			}
			out = append(out, map[string]any{"type": "function", "function": fn})
			continue
		}
		out = append(out, m)
	}
	return out, custom, nsMap, alias
}

// flatToolChoice tool_choice 点名了重名改名过的工具时，映射成出站扁平名。
func (m *responsesMeta) flatToolChoice(v any) any {
	if s, ok := v.(string); ok {
		if toolsForbidden(s) || s == "auto" || s == "required" {
			return s
		}
		if flat := m.names[[2]string{s, ""}]; flat != "" {
			return flat
		}
		return nil
	}
	t, ok := v.(map[string]any)
	if !ok {
		return v
	}
	typ, _ := t["type"].(string)
	if len(t) == 1 {
		switch typ {
		case "none", "auto", "required":
			return v
		default:
			return nil
		}
	}
	if typ != "custom" && typ != "function" {
		return nil
	}
	ns, _ := t["namespace"].(string)
	if _, ok := t["namespace"]; ok {
		if ns == "" {
			return nil
		}
		delete(t, "namespace")
	}
	if len(t) != 2 {
		return nil
	}
	if nested, ok := t["function"]; ok {
		t, _ = nested.(map[string]any)
		if len(t) != 1 || typ != "function" {
			return nil
		}
	}
	name, _ := t["name"].(string)
	flat := m.names[[2]string{name, ns}]
	if flat == "" || m.isCustom(flat) != (typ == "custom") {
		return nil
	}
	return map[string]any{"type": "function", "name": flat}
}

// appendVisibleReasoning 把两段思考文本按序拼接成回放用的 reasoning_content：任一为空
// 返回另一段；两段完全相同只留一份（客户端可能把同一段思考既放进 reasoning 项又内联在
// assistant 消息上，重复拼接会让上游读到两遍）；否则用 "\n" 连接。不做 trim：思考里的
// 缩进与换行按原样送达上游，模型才能按原始格式续读（对齐 workbuddy2api-hub 的同名修复）。
func appendVisibleReasoning(current, addition string) string {
	if addition == "" {
		return current
	}
	if current == "" {
		return addition
	}
	if current == addition {
		return current
	}
	return current + "\n" + addition
}

// Chat 只有一个 reasoning_content，不能把摘要和不同的原文互相覆盖。
func reasoningItemText(m map[string]any) (string, bool) {
	var text string
	for _, field := range []string{"summary", "content"} {
		var current string
		switch v := m[field].(type) {
		case nil:
			continue
		case string:
			current = v
		case []any:
			var parts []string
			for _, p := range v {
				part, _ := p.(map[string]any)
				t, ok := part["text"].(string)
				if !ok {
					return "", false
				}
				parts = append(parts, t)
			}
			current = strings.Join(parts, "\n")
		default:
			return "", false
		}
		if current != "" {
			if text != "" && text != current {
				return "", false
			}
			text = current
		}
	}
	return text, true
}

// replayMetaTypes 元数据/控制项：不生成消息。
var replayMetaTypes = map[string]bool{
	"additional_tools": true, "compaction_trigger": true,
	"local_shell_call": true, "local_shell_call_output": true,
}

// Hosted delivery receipts are not user inputs; never replay their image data as instructions.
func replayInert(m map[string]any) bool {
	typ, _ := m["type"].(string)
	return m["content"] == nil && m["output"] == nil && (replayMetaTypes[typ] || typ == "web_search_call" || typ == "image_generation_call")
}

// reasoningGroupTarget 从 start+1 起找 reasoning 项之后第一个「实质项」：跳过后续的
// reasoning（连续段同属一组）和
// replayInert 项。找不到返回 nil（对话到此结束）。
func reasoningGroupTarget(items []any, start int) map[string]any {
	for i := start + 1; i < len(items); i++ {
		m, ok := items[i].(map[string]any)
		if !ok {
			continue
		}
		if typ, _ := m["type"].(string); typ == "reasoning" || replayInert(m) {
			continue
		}
		return m
	}
	return nil
}

// reasoningStartsAssistant 判断前瞻目标是否会开启一段新的 assistant 内容（assistant
// 消息或工具调用批次）：会，则思考暂存等它落地；不会，则思考归前一条 assistant。
// target 为 nil（其后再无实质项）时返回 false。
func reasoningStartsAssistant(target map[string]any) bool {
	if target == nil {
		return false
	}
	typ, _ := target["type"].(string)
	switch typ {
	case "function_call", "custom_tool_call":
		return true
	case "message", "user", "":
		role, _ := target["role"].(string)
		return role == "assistant"
	}
	return false
}

// A nil result rejects the entire input; never invent a user or system role.
func convertInputItems(items []any, meta *responsesMeta) []any {
	out := make([]any, 0, len(items))
	// Validate the original identity before Chat flattens namespaces and custom calls.
	type callIdentity struct{ resultType, name, namespace, wireName string }
	calls := make(map[string]callIdentity)
	var pending []any
	var toolTurnText map[string]any
	// pendingReasoning 暂存 reasoning 项提取出的思考文本，等它所属的 assistant 内容
	// （正文消息或工具调用批次）落地时挂上去。此前这一段被整项丢弃，多轮长任务里
	// 上游看不到历史思考，读 reasoning 的模型家族（kimi/glm/minimax 等）多轮一致性
	// 校验就会退化，表现为「降智」。
	var pendingReasoning string
	flush := func() {
		if len(pending) == 0 {
			return
		}
		// Codex can emit text and calls as separate items of one turn; replaying two assistant turns can make Kimi stop after a progress line.
		msg := toolTurnText
		if msg == nil {
			msg = map[string]any{"role": "assistant", "content": ""}
			out = append(out, msg)
		}
		msg["tool_calls"] = pending
		if pendingReasoning != "" {
			// 工具调用前的思考段挂在同一批 assistant 上：思考与调用本是同一轮决策，
			// 拆开会让该轮在多轮校验里裸奔。
			msg["reasoning_content"] = appendVisibleReasoning(asString(msg["reasoning_content"]), pendingReasoning)
			pendingReasoning = ""
		}
		toolTurnText = nil
		pending = nil
	}
	for idx, it := range items {
		m, ok := it.(map[string]any)
		if !ok {
			return nil
		}
		typ, _ := m["type"].(string)
		if typ == "" && m["role"] == "tool" && asString(m["tool_call_id"]) != "" {
			// Chat-shaped tool results use the same pairing checks.
			m = map[string]any{"type": "function_call_output", "call_id": m["tool_call_id"],
				"name": m["name"], "namespace": m["namespace"], "output": m["content"]}
			typ = "function_call_output"
		}
		if replayInert(m) {
			continue
		}
		switch typ {
		case "reasoning":
			text, valid := reasoningItemText(m)
			if !valid || m["encrypted_content"] != nil {
				return nil
			}
			flush()
			if text != "" {
				merged := false
				// 前瞻判断归属：后面紧跟新的 assistant 内容就暂存等它落地；否则
				// （对话末尾、后面是 user/tool 边界）归前一条 assistant。
				if target := reasoningGroupTarget(items, idx); !reasoningStartsAssistant(target) && len(out) > 0 {
					if prev, ok := out[len(out)-1].(map[string]any); ok && prev["role"] == "assistant" {
						prev["reasoning_content"] = appendVisibleReasoning(asString(prev["reasoning_content"]), text)
						merged = true
					}
				}
				if !merged {
					pendingReasoning = appendVisibleReasoning(pendingReasoning, text)
				}
			}
			continue
		case "function_call", "custom_tool_call":
			if _, ok := m["name"].(string); !ok {
				return nil
			}
			if id, ok := m["call_id"].(string); !ok || id == "" {
				return nil
			}
			if _, ok := m["arguments"].(string); typ == "function_call" && !ok {
				return nil
			}
			if m["status"] != nil && m["status"] != "completed" {
				return nil
			}
			if typ == "custom_tool_call" {
				if input, ok := m["input"].(string); !ok || input == "" {
					return nil
				}
			}
			ns, ok := m["namespace"].(string)
			if !ok && m["namespace"] != nil {
				return nil
			}
			if meta != nil {
				if flat := meta.names[[2]string{asString(m["name"]), ns}]; flat != "" && meta.isCustom(flat) != (typ == "custom_tool_call") {
					return nil
				}
			}
			name := asString(m["name"])
			calls[asString(m["call_id"])] = callIdentity{typ + "_output", name, ns, meta.flatName(name, ns)}
			pending = append(pending, toToolCall(m, meta))
			continue
		case "function_call_output", "custom_tool_call_output":
			flush()
			toolTurnText = nil
			id, _ := m["call_id"].(string)
			// A tool result cannot carry images on the chat wire. Moving them would invent a user turn.
			text, ok := convertContent(m["output"]).(string)
			call := calls[id]
			if id == "" || !ok || pendingReasoning != "" || typ != call.resultType ||
				(m["name"] != nil && m["name"] != call.name) ||
				(m["namespace"] != nil && m["namespace"] != call.namespace) {
				return nil
			}
			delete(calls, id)
			msg := map[string]any{"role": "tool", "tool_call_id": id, "content": text}
			if m["name"] != nil {
				msg["name"] = call.wireName
			}
			out = append(out, msg)
			continue
		case "", "message":
		default:
			return nil
		}
		flush()
		toolTurnText = nil
		role, _ := m["role"].(string)
		switch role {
		case "user", "system", "developer", "assistant":
		default:
			return nil
		}
		rawContent := m["content"]
		var refusal string
		if parts, ok := rawContent.([]any); role == "assistant" && ok && len(parts) > 0 {
			last, _ := parts[len(parts)-1].(map[string]any)
			if last["type"] == "refusal" {
				refusal, ok = last["refusal"].(string)
				if !ok || refusal == "" {
					return nil
				}
				rawContent = parts[:len(parts)-1]
			}
		}
		content := convertContent(rawContent)
		if content == nil && !(role == "assistant" && m["content"] == nil && m["tool_calls"] != nil) {
			return nil
		}
		msg := map[string]any{"role": role, "content": content}
		if refusal != "" {
			msg["refusal"] = refusal
		}
		if name, ok := m["name"].(string); ok {
			msg["name"] = name
		}
		if role == "assistant" {
			// 思考与正文/工具声明同轮保真：pendingReasoning 是这轮正前的思考项；
			// Chat 形状回放的 assistant 还可能内联 reasoning_content 与 tool_calls——
			// 丢 tool_calls 会造出孤儿 tool 消息（上游 11148），丢思考则该轮裸奔。
			if pendingReasoning != "" {
				msg["reasoning_content"] = pendingReasoning
				pendingReasoning = ""
			}
			if rc := asString(m["reasoning_content"]); rc != "" {
				msg["reasoning_content"] = appendVisibleReasoning(asString(msg["reasoning_content"]), rc)
			}
			if tcs, ok := m["tool_calls"].([]any); !ok && m["tool_calls"] != nil {
				return nil
			} else if len(tcs) > 0 {
				for _, raw := range tcs {
					tc, _ := raw.(map[string]any)
					fn, _ := tc["function"].(map[string]any)
					name, _ := fn["name"].(string)
					calls[asString(tc["id"])] = callIdentity{"function_call_output", name, "", name}
				}
				msg["tool_calls"] = tcs
			} else if asString(msg["content"]) != "" && m["phase"] != "final_answer" {
				toolTurnText = msg
			}
		} else if pendingReasoning != "" {
			return nil
		}
		out = append(out, msg)
	}
	flush()
	if pendingReasoning != "" {
		return nil
	}
	return out
}

func toToolCall(m map[string]any, meta *responsesMeta) map[string]any {
	callID := asString(m["call_id"])
	args := asString(m["arguments"])
	if asString(m["type"]) == "custom_tool_call" {
		// freeform 输入是整段字符串：打包成与降级工具对称的 {"input": ...}。
		args = marshalCustomInput(m["input"])
	}
	// 历史里客户端用自己声明的原名；重名改名过的要映射成我们声明的出站名，否则对不上。
	// 客户端回传的 item 若带 namespace，用它消歧同名工具。
	return map[string]any{
		"id":   callID,
		"type": "function",
		"function": map[string]any{
			"name":      meta.flatName(asString(m["name"]), asString(m["namespace"])),
			"arguments": args,
		},
	}
}

func convertContent(c any) any {
	switch v := c.(type) {
	case string:
		return v
	case []any:
		var texts []string
		var parts []any
		hasNonText := false
		for _, p := range v {
			m, ok := p.(map[string]any)
			if !ok {
				return nil
			}
			typ, _ := m["type"].(string)
			switch typ {
			case "input_text", "output_text", "text", "":
				t, ok := m["text"].(string)
				if !ok {
					return nil
				}
				texts = append(texts, t)
				parts = append(parts, map[string]any{"type": "text", "text": t})
			case "input_image", "image_url":
				hasNonText = true
				url := imageURLFrom(m)
				if url == "" || m["file_id"] != nil {
					return nil
				}
				image, _ := m["image_url"].(map[string]any)
				if image == nil {
					image = map[string]any{"url": url}
				}
				if m["detail"] != nil {
					detail, ok := m["detail"].(string)
					if !ok || (image["detail"] != nil && image["detail"] != detail) {
						return nil
					}
					image["detail"] = detail
				}
				parts = append(parts, map[string]any{"type": "image_url", "image_url": image})
			default:
				return nil
			}
		}
		if !hasNonText {
			return strings.Join(texts, "")
		}
		return parts
	default:
		return nil
	}
}

func imageURLFrom(m map[string]any) string {
	switch u := m["image_url"].(type) {
	case string:
		return u
	case map[string]any:
		url, _ := u["url"].(string)
		return url
	}
	url, _ := m["url"].(string)
	return url
}

func asString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case nil:
		return ""
	default:
		b, err := json.Marshal(t)
		if err != nil {
			return ""
		}
		return string(b)
	}
}

func asContentString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case []any:
		var b strings.Builder
		for _, p := range t {
			if m, ok := p.(map[string]any); ok {
				b.WriteString(asString(m["text"]))
			}
		}
		return b.String()
	default:
		return asString(v)
	}
}

func responseParts(text, refusal string) []any {
	var parts []any
	if text != "" || refusal == "" {
		parts = append(parts, map[string]any{"type": "output_text", "text": text})
	}
	if refusal != "" {
		parts = append(parts, map[string]any{"type": "refusal", "refusal": refusal})
	}
	return parts
}

func chatCompletionToResponse(obj map[string]any, meta *responsesMeta) map[string]any {
	id, _ := obj["id"].(string)
	model, _ := obj["model"].(string)
	var created int64
	switch v := obj["created"].(type) {
	case float64:
		created = int64(v)
	case int64:
		created = v
	case int:
		created = int64(v)
	}
	var msg map[string]any
	fr := ""
	if chs, ok := obj["choices"].([]any); ok && len(chs) > 0 {
		if c, ok := chs[0].(map[string]any); ok {
			msg, _ = c["message"].(map[string]any)
			fr, _ = c["finish_reason"].(string)
		}
	}
	status, details := responsesStatusFromFinish(fr)
	tcs, ok := msg["tool_calls"].([]any)
	x := streamState{id: id, status: status, incompleteDetails: details, finish: fr, invalidTool: !ok && msg["tool_calls"] != nil}
	if len(tcs) > 0 {
		x.addToolDeltas(tcs, false)
	}
	items := x.toolItems(meta)
	status, details = x.status, x.incompleteDetails
	output := []any{}
	if msg != nil {
		if rc, ok := msg["reasoning_content"].(string); ok && rc != "" {
			output = append(output, map[string]any{
				"id":      fmt.Sprintf("rs_%s_%d", id, len(output)),
				"type":    "reasoning",
				"status":  status,
				"summary": []any{map[string]any{"type": "summary_text", "text": rc}},
			})
		}
		content, _ := msg["content"].(string)
		refusal, _ := msg["refusal"].(string)
		if content != "" || refusal != "" || len(tcs) == 0 {
			phase := "final_answer"
			if len(tcs) > 0 {
				phase = "commentary"
			}
			output = append(output, map[string]any{
				"id":      fmt.Sprintf("msg_%s_%d", id, len(output)),
				"type":    "message",
				"status":  status,
				"phase":   phase,
				"role":    "assistant",
				"content": responseParts(content, refusal),
			})
		}
		for _, item := range items {
			output = append(output, item)
		}
	}
	// 网关侧已执行完的托管工具产出（image_generation_call）排在最前：它们在对话开始
	// 之前就完成了，客户端按序渲染。
	if meta != nil && len(meta.preItems) > 0 {
		output = append(append([]any{}, meta.preItems...), output...)
	}
	// 非流式同样不允许 output:null（nil 切片）：空响应是合法形态。
	if output == nil {
		output = []any{}
	}
	out := map[string]any{
		"id":         respID(id),
		"object":     "response",
		"created_at": created,
		"status":     status,
		"model":      model,
		"output":     output,
	}
	if details != nil {
		out["incomplete_details"] = details
	}
	if u, ok := obj["usage"].(map[string]any); ok && u != nil {
		out["usage"] = convertUsage(u)
	}
	return out
}

func convertUsage(u map[string]any) map[string]any {
	out := map[string]any{}
	if v, ok := usageToken(u, "prompt_tokens"); ok {
		out["input_tokens"] = v
	}
	if v, ok := usageToken(u, "completion_tokens"); ok {
		out["output_tokens"] = v
	}
	if v, ok := usageToken(u, "total_tokens"); ok {
		out["total_tokens"] = v
	}
	// Responses 客户端的缓存读数在 input_tokens_details.cached_tokens（Codex 据此
	// 显示 cached），上游通常写在 prompt_tokens_details.cached_tokens，部分渠道只给
	// 平铺别名。null / 缺键一律按「未观测」处理：不下发，也不补 0——补 0 等于把
	// 「不知道」伪装成「没命中」。
	inputDetails := map[string]any{}
	if c, ok := usageCachedTokens(u); ok {
		inputDetails["cached_tokens"] = c
	}
	if d, ok := u["prompt_tokens_details"].(map[string]any); ok {
		for k, v := range d {
			if k != "cached_tokens" && v != nil {
				inputDetails[k] = v
			}
		}
	}
	out["input_tokens_details"] = inputDetails

	// output_tokens_details.reasoning_tokens 是 Responses 的规范字段（默认 0）：
	// 缺了它，客户端会把思考 token 全算进正文。上游两个字段同值都见过：
	// completion_tokens_details.reasoning_tokens 与顶层 completion_thinking_tokens。
	outputDetails := map[string]any{"reasoning_tokens": float64(0)}
	if v, ok := usageReasoningTokens(u); ok {
		outputDetails["reasoning_tokens"] = v
	}
	if d, ok := u["completion_tokens_details"].(map[string]any); ok {
		for k, v := range d {
			if k != "reasoning_tokens" && v != nil {
				outputDetails[k] = v
			}
		}
	}
	out["output_tokens_details"] = outputDetails
	return out
}

// usageNum 把 usage 里的计数字段转成非负 float64；null（键存在、值为 nil）、
// 字符串、负数一律视为「未观测」。只判 `v, ok := m[k]` 会把 nil 当有效值下发，
// 序列化后就是 "cached_tokens":null。
func usageNum(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, n >= 0
	case float32:
		return float64(n), n >= 0
	case int:
		return float64(n), n >= 0
	case int64:
		return float64(n), n >= 0
	case json.Number:
		f, err := n.Float64()
		return f, err == nil && f >= 0
	}
	return 0, false
}

// usageToken 返回 usage 计数字段并保留原值类型（int 仍是 int，float64 仍是
// float64）：顶层三个 token 字段只做「是不是数字」的过滤，不做类型归一，
// 免得改掉调用方拿到的类型。
func usageToken(m map[string]any, key string) (any, bool) {
	v := m[key]
	if _, ok := usageNum(v); !ok {
		return nil, false
	}
	return v, true
}

// usageCachedTokens 按优先级取缓存命中数：
// prompt_tokens_details.cached_tokens → prompt_cache_hit_tokens →
// cache_read_input_tokens → cached_tokens。
// 前一级是 0 时继续看平铺别名（与上游同为「显式 0 也可被更可信的别名覆盖」）；
// 全都没有才返回 ok=false。
func usageCachedTokens(u map[string]any) (float64, bool) {
	best, ok := 0.0, false
	if d, isMap := u["prompt_tokens_details"].(map[string]any); isMap {
		best, ok = usageNum(d["cached_tokens"])
	}
	if !ok || best == 0 {
		for _, k := range []string{"prompt_cache_hit_tokens", "cache_read_input_tokens", "cached_tokens"} {
			if v, hit := usageNum(u[k]); hit {
				best, ok = v, true
				break
			}
		}
	}
	return best, ok
}

// usageReasoningTokens 取思考 token 数：优先
// completion_tokens_details.reasoning_tokens，为 0/缺省时退
// completion_thinking_tokens（只认正数）。都没有返回 ok=false，由调用方落 0。
func usageReasoningTokens(u map[string]any) (float64, bool) {
	if d, ok := u["completion_tokens_details"].(map[string]any); ok {
		if v, hit := usageNum(d["reasoning_tokens"]); hit && v > 0 {
			return v, true
		}
	}
	if v, hit := usageNum(u["completion_thinking_tokens"]); hit && v > 0 {
		return v, true
	}
	return 0, false
}

func respID(chatID string) string {
	if chatID == "" {
		chatID = "wb2api"
	}
	if strings.HasPrefix(chatID, "resp_") {
		return chatID
	}
	return "resp_" + chatID
}

type responsesWriter struct {
	http.ResponseWriter
	delivery           protocolDelivery
	stream             bool
	status             int
	hdrSent            bool
	rest               []byte
	body               []byte
	x                  streamState
	meta               *responsesMeta
	allowReasoningOnly bool // 声明 SendToUser 等显式外发工具的 Agent 允许合法静默思考收尾
	probeAnswer        bool // A no-call probe is the final assistant turn, even without visible text.
	aborted            bool // 客户端已走：finish 什么都不写（否则流式会补一条 200 + response.failed，被记成成功）
	// state / store 有状态请求的解析结果与档案表；state 为 nil 或 enabled=false 时
	// 所有存档动作都是 no-op，行为与旧版一致。
	state *responsesState
	store *responsesStore
}

// archiving 本请求是否需要落库（见 parseResponsesState）。
func (w *responsesWriter) archiving() bool {
	return w.store != nil && w.state != nil && w.state.enabled
}

// responseID 回给客户端的 id：有状态请求一律用网关自己生成的那个（cancel 要在首个
// chunk 前就有 id，上游 id 跨账号轮转时还可能重复）。
func (w *responsesWriter) responseID() string {
	if w.state != nil && w.state.id != "" {
		return w.state.id
	}
	return respID(w.x.id)
}

// cancelled 档案是否已被 cancel 抢先置为终态：是的话回程不再发 completed/failed。
func (w *responsesWriter) cancelled() bool {
	return w.archiving() && w.store.isCancelled(w.state.id)
}

// archive 成品对象落库；取消先手赢的判定在 store.complete 里。
func (w *responsesWriter) archive(resp map[string]any, status string) {
	if !w.archiving() {
		return
	}
	var hosted []any
	if w.meta != nil {
		hosted = w.meta.hostedHistory
	}
	w.store.completeWithHistory(w.state.id, resp, status, hosted)
}

// discardRecord 请求异常结束（客户端断开 / 上游错误）时清掉在途档案，别让一个永远
// in_progress 的记录占着 TTL 和 GET。
func (w *responsesWriter) discardRecord() {
	if w.archiving() {
		w.store.discard(w.state.id)
	}
}

// abort 客户端已断开时收尾：把状态码直接交给底层写入器（请求统计据此记 499），之后不再写任何内容。
func (w *responsesWriter) abort(code int) {
	w.aborted, w.status = true, code
	w.ResponseWriter.WriteHeader(code)
	w.discardRecord()
}

type streamState struct {
	created, failed, completed bool
	finish                     string
	invalidTool                bool
	hasTools                   bool
	id, model                  string
	createdAt                  int64
	outN                       int
	seq                        int // SSE 事件序号（sequence_number，当前 Responses wire 契约要求）
	status                     string
	incompleteDetails          map[string]any
	reasoningOpen              bool
	reasoningIdx               int
	reasoningID                string
	reasoningText              strings.Builder
	messageOpen, textOpen      bool
	messageIdx                 int
	msgID                      string
	messageText, refusal       strings.Builder
	tools                      map[int]*toolAcc
	toolOrder                  []int
	usage                      map[string]any
	output                     []any
}

type toolAcc struct {
	id, name string
	args     strings.Builder
	parts    []string
}

func (w *responsesWriter) Header() http.Header { return w.ResponseWriter.Header() }

func (w *responsesWriter) WriteHeader(code int) { w.status = code }

func (w *responsesWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *responsesWriter) Write(p []byte) (int, error) {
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
				w.aborted = true
				w.discardRecord()
				return len(p), err
			}
		}
		return len(p), nil
	}
	w.body = append(w.body, p...)
	return len(p), nil
}

func (w *responsesWriter) finish() {
	if w.aborted {
		return
	}
	// 已被 cancel 抢先置为终态：回程到此为止，不再补 completed/failed（cancel 端点已经
	// 把 status=cancelled 的对象交给了调用方，这里再写一条会让同一条响应有两个终态）。
	if w.cancelled() {
		return
	}
	if w.stream {
		if strings.Contains(w.Header().Get("Content-Type"), "event-stream") || w.hdrSent {
			if !w.x.created && !w.x.completed && !w.x.failed {
				_ = w.emitFailed(nil)
				return
			}
			if w.x.created && !w.x.completed && !w.x.failed {
				if w.x.finish == "" {
					w.applyFinishReason("length")
				}
				if w.closeOpenItems() == nil {
					_ = w.emitCompleted()
				} else {
					w.discardRecord()
				}
			}
			return
		}
		_ = w.emitJSONErrorAsFailed()
		return
	}
	w.flushJSON()
}

func (w *responsesWriter) flushJSON() {
	status := w.status
	if status == 0 {
		status = http.StatusOK
	}
	w.Header().Set("Content-Type", "application/json")
	if len(w.body) == 0 {
		w.discardRecord()
		w.ResponseWriter.WriteHeader(status)
		return
	}
	var obj map[string]any
	if json.Unmarshal(w.body, &obj) != nil {
		w.ResponseWriter.WriteHeader(status)
		_, _ = w.ResponseWriter.Write(w.body)
		w.discardRecord()
		return
	}
	if _, hasErr := obj["error"]; hasErr {
		w.ResponseWriter.WriteHeader(status)
		_, _ = protocolJSONWriter{w.ResponseWriter, &w.delivery, "failed"}.Write(w.body)
		w.discardRecord()
		return
	}
	resp := chatCompletionToResponse(obj, w.meta)
	// 有状态请求的 id 用网关生成的那个（与流式侧 response.created 同一个 id）。
	if w.state != nil && w.state.id != "" {
		resp["id"] = w.state.id
	}
	raw, err := json.Marshal(resp)
	if err != nil {
		w.ResponseWriter.WriteHeader(status)
		_, _ = w.ResponseWriter.Write(w.body)
		w.discardRecord()
		return
	}
	// 非流式同一条判据：只有思考、没有正文与工具调用 → 502 让客户端重试，不再回
	// 一个「成功但内容为空」的 Responses 对象（客户端会把空 output 当模型没话说的
	// 正常收尾）。流式侧见 emitCompleted 的同名判定。
	if resp["status"] != "incomplete" && !w.allowReasoningOnly && !w.probeAnswer && responsesReasoningOnly(raw) {
		log.Printf("WARN: [responses] 非流式：上游只返回思考、正文与工具调用皆空 → 502 empty_reasoning_only（交客户端重试）")
		w.discardRecord()
		writeOpenAIError(protocolJSONWriter{w.ResponseWriter, &w.delivery, "failed"}, http.StatusBadGateway, "empty_reasoning_only",
			"upstream returned reasoning without output text; retry")
		return
	}
	if w.archiving() && !w.store.beginDelivery(w.state.id) {
		return
	}
	w.ResponseWriter.WriteHeader(status)
	if n, err := w.ResponseWriter.Write(raw); err != nil || n != len(raw) {
		w.discardRecord()
		return
	}
	w.delivery.finish = responseStatusOf(resp)
	w.archive(resp, w.delivery.finish)
}

// responseStatusOf 取成品对象自己的 status（缺省按 completed：上游正常收尾才会走到这里）。
func responseStatusOf(resp map[string]any) string {
	if s := asString(resp["status"]); s != "" {
		return s
	}
	return "completed"
}

// responsesReasoningOnly 判定序列化后的 Responses 对象是否「只有 reasoning item」：
// output 里既没有非空正文也没有 reasoning / message 之外的任何 item，但至少有一个 reasoning item。与流式侧
// 的 reasoningOnlyNoOutput 同口径，只是这里只能看成品 JSON。
//
// message 要按**文本内容**判，不能只看 type：chatCompletionToResponse 对空正文也会
// 产出一个 {"type":"message","content":[{"text":""}]} 的壳，只看 type 会把它当成
// 有效输出、永远不触发。
func responsesReasoningOnly(raw []byte) bool {
	var obj struct {
		Output []struct {
			Type    string `json:"type"`
			Content []struct {
				Text    string `json:"text"`
				Refusal string `json:"refusal"`
			} `json:"content"`
		} `json:"output"`
		OutputText string `json:"output_text"`
	}
	if json.Unmarshal(raw, &obj) != nil {
		return false
	}
	if strings.TrimSpace(obj.OutputText) != "" {
		return false
	}
	hasReasoning := false
	for _, it := range obj.Output {
		switch it.Type {
		case "reasoning":
			hasReasoning = true
		case "message":
			for _, c := range it.Content {
				if strings.TrimSpace(c.Text) != "" || c.Refusal != "" {
					return false
				}
			}
		default:
			// 其余类型一律算产出（排除法，与流式同口径）：白名单漏掉的类型——如网关已交付、
			// 已扣费的 image_generation_call——会被误判成 502，客户端重试再出一遍图。
			return false
		}
	}
	return hasReasoning
}

func (w *responsesWriter) emitJSONErrorAsFailed() error {
	var obj map[string]any
	_ = json.Unmarshal(w.body, &obj)
	return w.emitFailed(obj["error"])
}

func (w *responsesWriter) handleFrame(frame string) error {
	if w.x.failed || w.x.completed {
		return nil
	}
	// SSE 注释帧（上游 ": heartbeat"、本层 ": keepalive"）：协议规定的 no-op，
	// 但**必须透传给客户端**——它的唯一作用就是让连接「有字节流动」，吞掉等于
	// 把上游的保活变成客户端可见的静默，CodeBuddy/Codex 的 stream idle 超时
	// 会据此掐线。注释不占 sequence_number（对事件序无感知）。
	if strings.HasPrefix(frame, ":") {
		return w.emitRaw(frame + "\n\n")
	}
	if frame == "data: [DONE]" {
		if err := w.closeOpenItems(); err != nil {
			return err
		}
		return w.emitCompleted()
	}
	payload, ok := strings.CutPrefix(frame, "data: ")
	if !ok {
		return nil
	}
	var obj map[string]any
	if json.Unmarshal([]byte(payload), &obj) != nil {
		return w.emitFailed(nil)
	}
	if errObj, ok := obj["error"]; ok {
		return w.emitFailed(errObj)
	}
	return w.handleChunk(obj)
}

func (w *responsesWriter) handleChunk(obj map[string]any) error {
	if !w.x.created {
		id, _ := obj["id"].(string)
		if id == "" {
			id = fmt.Sprintf("wb2a-%d", time.Now().UnixNano())
		}
		model, _ := obj["model"].(string)
		w.x.id = id
		w.x.model = model
		// 有状态请求从第一条事件起就用网关 id：客户端可能在上游首个 chunk 之前就调
		// cancel，那时只有我们自己生成的 id 可用。
		if w.state != nil && w.state.id != "" {
			w.x.id = w.state.id
		}
		w.x.created = true
		if v, ok := obj["created"].(float64); ok && v > 0 {
			w.x.createdAt = int64(v)
		} else {
			w.x.createdAt = time.Now().Unix()
		}
		if err := w.emit("response.created", map[string]any{
			"response": map[string]any{
				"id":         w.responseID(),
				"object":     "response",
				"status":     "in_progress",
				"created_at": w.x.createdAt,
				"model":      model,
				"output":     []any{},
			},
		}); err != nil {
			return err
		}
		if err := w.emitPreItems(); err != nil {
			return err
		}
	}
	if u, ok := obj["usage"].(map[string]any); ok && u != nil {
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
	if delta, _ := c["delta"].(map[string]any); delta != nil {
		if rc, ok := delta["reasoning_content"].(string); ok && rc != "" {
			if err := w.ensureReasoning(); err != nil {
				return err
			}
			w.x.reasoningText.WriteString(rc)
			if err := w.emit("response.reasoning_summary_text.delta", map[string]any{
				"item_id":       w.x.reasoningID,
				"output_index":  w.x.reasoningIdx,
				"summary_index": 0,
				"delta":         rc,
			}); err != nil {
				return err
			}
		}
		if txt, ok := delta["content"].(string); ok && txt != "" {
			if err := w.ensureMessageText(); err != nil {
				return err
			}
			w.x.messageText.WriteString(txt)
			if err := w.emit("response.output_text.delta", map[string]any{
				"item_id":       w.x.msgID,
				"output_index":  w.x.messageIdx,
				"content_index": 0,
				"delta":         txt,
			}); err != nil {
				return err
			}
		}
		if s, _ := delta["refusal"].(string); s != "" {
			w.x.refusal.WriteString(s)
		}
		if tcs, ok := delta["tool_calls"].([]any); len(tcs) > 0 {
			if w.x.finish != "" {
				w.x.invalidTool = true
			}
			w.x.addToolDeltas(tcs, true)
		} else if !ok && delta["tool_calls"] != nil {
			w.x.invalidTool = true
		}
	}
	if fr, ok := c["finish_reason"].(string); ok && fr != "" {
		if w.x.finish != "" && w.x.finish != fr {
			w.x.invalidTool = true
			return nil
		}
		w.x.finish = fr
		w.applyFinishReason(fr)
	}
	return nil
}

// applyFinishReason 把上游截断如实映射成 incomplete（relaykit 同款语义）：
// max_output_tokens / content_filter 都不允许伪装成 completed，否则客户端
// （Codex）会把被截断的输出当作完整结果。
func (w *responsesWriter) applyFinishReason(fr string) {
	status, details := responsesStatusFromFinish(fr)
	if status != "" {
		w.x.status = status
		w.x.incompleteDetails = details
	}
}

func responsesStatusFromFinish(fr string) (string, map[string]any) {
	switch strings.TrimSpace(fr) {
	case "length", "max_tokens":
		return "incomplete", map[string]any{"reason": "max_output_tokens"}
	case "content_filter":
		return "incomplete", map[string]any{"reason": "content_filter"}
	case "stop", "tool_calls":
		return "completed", nil
	default:
		return "incomplete", map[string]any{"reason": "unknown_finish_reason"}
	}
}

// itemStatus 关闭 item 时用的状态：截断时 item 也要标 incomplete。
func (w *responsesWriter) itemStatus() string {
	if w.x.status == "incomplete" {
		return "incomplete"
	}
	return "completed"
}

func (w *responsesWriter) nextIdx() int {
	i := w.x.outN
	w.x.outN++
	return i
}

func (w *responsesWriter) ensureReasoning() error {
	if w.x.reasoningOpen {
		return nil
	}
	w.x.reasoningIdx = w.nextIdx()
	w.x.reasoningID = fmt.Sprintf("rs_%s_%d", w.x.id, w.x.reasoningIdx)
	w.x.reasoningOpen = true
	if err := w.emit("response.output_item.added", map[string]any{
		"output_index": w.x.reasoningIdx,
		"item": map[string]any{
			"id":      w.x.reasoningID,
			"type":    "reasoning",
			"summary": []any{},
		},
	}); err != nil {
		return err
	}
	return w.emit("response.reasoning_summary_part.added", map[string]any{
		"item_id":       w.x.reasoningID,
		"output_index":  w.x.reasoningIdx,
		"summary_index": 0,
		"part":          map[string]any{"type": "summary_text"},
	})
}

func (w *responsesWriter) ensureMessageText() error {
	// 这里**不**收尾 reasoning：上游会把 reasoning_content 与 content 交错下发
	// （思考→正文→再思考），首段正文就 done 掉会让后续思考重开一个 item，
	// 客户端表现为「思考→显示→又思考」反复循环。reasoning 只在换工具调用或
	// 收尾时关闭（新段落由 ensureReasoning 记住新的 item id）。
	if w.x.textOpen {
		return nil
	}
	if err := w.ensureMessage(); err != nil {
		return err
	}
	w.x.textOpen = true
	return w.emit("response.content_part.added", map[string]any{
		"item_id": w.x.msgID, "output_index": w.x.messageIdx, "content_index": 0,
		"part": map[string]any{"type": "output_text", "text": ""},
	})
}

func (w *responsesWriter) ensureMessage() error {
	if !w.x.messageOpen {
		w.x.messageIdx = w.nextIdx()
		w.x.msgID = fmt.Sprintf("msg_%s_%d", w.x.id, w.x.messageIdx)
		w.x.messageOpen = true
		if err := w.emit("response.output_item.added", map[string]any{
			"output_index": w.x.messageIdx,
			"item": map[string]any{
				"id":      w.x.msgID,
				"type":    "message",
				"status":  "in_progress",
				"role":    "assistant",
				"content": []any{},
			},
		}); err != nil {
			return err
		}
	}
	return nil
}

// Keep arguments private until the entire parallel batch has a trustworthy terminal.
func (x *streamState) addToolDeltas(tcs []any, stream bool) {
	x.hasTools = true
	if x.tools == nil {
		x.tools = map[int]*toolAcc{}
	}
	for i, raw := range tcs {
		tc, _ := raw.(map[string]any)
		idx := i
		if stream && tc["index"] != nil {
			n, ok := tc["index"].(float64)
			if !ok || n < 0 || float64(int(n)) != n {
				x.invalidTool = true
				continue
			}
			idx = int(n)
		}
		acc := x.tools[idx]
		if acc == nil {
			acc = &toolAcc{}
			x.tools[idx] = acc
			x.toolOrder = append(x.toolOrder, idx)
		}
		fn, _ := tc["function"].(map[string]any)
		id, idOK := tc["id"].(string)
		name, nameOK := fn["name"].(string)
		args, argsOK := fn["arguments"].(string)
		if tc == nil || tc["type"] != nil && tc["type"] != "function" || fn == nil && tc["function"] != nil ||
			!argsOK && fn["arguments"] != nil || !idOK && tc["id"] != nil || !nameOK && fn["name"] != nil ||
			id != "" && acc.id != "" && id != acc.id || name != "" && acc.name != "" && name != acc.name {
			x.invalidTool = true
		}
		if id != "" {
			acc.id = id
		}
		if name != "" {
			acc.name = name
		}
		acc.args.WriteString(args)
		if stream && acc.name != "" && (args != "" || len(acc.parts) == 0 && acc.args.Len() > 0) {
			if len(acc.parts) == 0 {
				args = acc.args.String()
			}
			acc.parts = append(acc.parts, args)
		}
	}
}

func (x *streamState) toolItems(meta *responsesMeta) []map[string]any {
	if len(x.toolOrder) == 0 && !x.invalidTool && x.finish != "tool_calls" {
		return nil
	}
	valid := !x.invalidTool && x.finish == "tool_calls" && len(x.toolOrder) > 0 && x.status == "completed"
	seen := map[string]bool{}
	var items []map[string]any
	for _, idx := range x.toolOrder {
		acc := x.tools[idx]
		if strings.TrimSpace(acc.name) == "" {
			log.Printf("WARN: [responses] 上游给了工具调用但缺函数名 idx=%d", idx)
			valid = false
			continue
		}
		if acc.id == "" {
			valid = false
			acc.id = fmt.Sprintf("call_%s_%d", x.id, idx)
		}
		if seen[acc.id] || strings.TrimSpace(acc.id) == "" {
			valid = false
		}
		seen[acc.id] = true
		acc.name = meta.wireName(acc.name)
		item := map[string]any{"name": acc.name, "id": acc.id, "call_id": acc.id, "status": "completed"}
		meta.fixupItem(item)
		key := [2]string{asString(item["name"]), asString(item["namespace"])}
		if meta != nil && (meta.forbidden || meta.selected != "" && meta.selected != acc.name || meta.names != nil && meta.names[key] != acc.name) {
			valid = false
		}
		args := acc.args.String()
		if meta.isCustom(acc.name) {
			input, ok := unwrapCustomInput(args)
			if !ok {
				valid = false
			}
			item["type"], item["input"] = "custom_tool_call", input
			acc.parts = []string{input}
		} else {
			if !strings.HasPrefix(strings.TrimSpace(args), "{") || !json.Valid([]byte(args)) {
				valid = false
			}
			item["type"], item["arguments"] = "function_call", args
		}
		items = append(items, item)
	}
	if !valid {
		if x.status != "incomplete" {
			x.status = "incomplete"
			x.incompleteDetails = map[string]any{"reason": "invalid_tool_call"}
		}
		for _, item := range items {
			item["status"] = "incomplete"
			if item["type"] == "function_call" {
				item["arguments"] = ""
			} else {
				item["input"] = ""
			}
		}
	}
	return items
}

func (w *responsesWriter) closeOpenItems() error {
	items := w.x.toolItems(w.meta)
	if err := w.closeReasoning(); err != nil {
		return err
	}
	if err := w.closeMessage(); err != nil {
		return err
	}
	for i, item := range items {
		idx := w.nextIdx()
		field, event := "arguments", "response.function_call_arguments"
		if item["type"] == "custom_tool_call" {
			field, event = "input", "response.custom_tool_call_input"
		}
		head := maps.Clone(item)
		head[field] = ""
		head["status"] = "in_progress"
		if err := w.emit("response.output_item.added", map[string]any{"output_index": idx, "item": head}); err != nil {
			return err
		}
		if item["status"] == "completed" {
			for _, part := range w.x.tools[w.x.toolOrder[i]].parts {
				if err := w.emit(event+".delta", map[string]any{"item_id": item["id"], "output_index": idx, "delta": part}); err != nil {
					return err
				}
			}
			if err := w.emit(event+".done", map[string]any{"item_id": item["id"], "output_index": idx, field: item[field]}); err != nil {
				return err
			}
		}
		if err := w.emit("response.output_item.done", map[string]any{"output_index": idx, "item": item}); err != nil {
			return err
		}
		w.x.output = append(w.x.output, item)
	}
	return nil
}

func (w *responsesWriter) closeReasoning() error {
	if !w.x.reasoningOpen {
		return nil
	}
	text := w.x.reasoningText.String()
	if err := w.emit("response.reasoning_summary_text.done", map[string]any{
		"item_id":       w.x.reasoningID,
		"output_index":  w.x.reasoningIdx,
		"summary_index": 0,
		"text":          text,
	}); err != nil {
		return err
	}
	if err := w.emit("response.reasoning_summary_part.done", map[string]any{
		"item_id":       w.x.reasoningID,
		"output_index":  w.x.reasoningIdx,
		"summary_index": 0,
		"part":          map[string]any{"type": "summary_text", "text": text},
	}); err != nil {
		return err
	}
	// ponytail: Codex 消费 summary 事件族；聊天上游的 reasoning_content 无
	// 「摘要 vs 原文」之分，统一作为 summary 下发（relaykit 同款）。
	item := map[string]any{
		"id":      w.x.reasoningID,
		"type":    "reasoning",
		"status":  w.itemStatus(),
		"summary": []any{map[string]any{"type": "summary_text", "text": text}},
	}
	if err := w.emit("response.output_item.done", map[string]any{
		"output_index": w.x.reasoningIdx,
		"item":         item,
	}); err != nil {
		return err
	}
	w.x.output = append(w.x.output, item)
	w.x.reasoningOpen = false
	return nil
}

func (w *responsesWriter) closeMessage() error {
	if w.probeAnswer && !w.x.messageOpen && w.x.refusal.Len() == 0 {
		if err := w.ensureMessageText(); err != nil {
			return err
		}
	}
	if w.x.refusal.Len() > 0 {
		if err := w.ensureMessage(); err != nil {
			return err
		}
	}
	if !w.x.messageOpen {
		return nil
	}
	if w.x.textOpen {
		if err := w.emit("response.output_text.done", map[string]any{
			"item_id":       w.x.msgID,
			"output_index":  w.x.messageIdx,
			"content_index": 0,
			"text":          w.x.messageText.String(),
		}); err != nil {
			return err
		}
		if err := w.emit("response.content_part.done", map[string]any{
			"item_id":       w.x.msgID,
			"output_index":  w.x.messageIdx,
			"content_index": 0,
		}); err != nil {
			return err
		}
		w.x.textOpen = false
	}
	parts := responseParts(w.x.messageText.String(), w.x.refusal.String())
	if w.x.refusal.Len() > 0 {
		idx := len(parts) - 1
		for _, e := range []struct {
			event, key string
			value      any
		}{
			{"response.content_part.added", "part", map[string]any{"type": "refusal", "refusal": ""}},
			{"response.refusal.delta", "delta", w.x.refusal.String()},
			{"response.refusal.done", "refusal", w.x.refusal.String()},
			{"response.content_part.done", "part", parts[idx]},
		} {
			if err := w.emit(e.event, map[string]any{"item_id": w.x.msgID, "output_index": w.x.messageIdx, "content_index": idx, e.key: e.value}); err != nil {
				return err
			}
		}
	}
	phase := "final_answer"
	if w.x.hasTools || len(w.x.toolOrder) > 0 || len(w.x.tools) > 0 {
		phase = "commentary"
	}
	item := map[string]any{
		"id":      w.x.msgID,
		"type":    "message",
		"status":  w.itemStatus(),
		"phase":   phase,
		"role":    "assistant",
		"content": parts,
	}
	if err := w.emit("response.output_item.done", map[string]any{
		"output_index": w.x.messageIdx,
		"item":         item,
	}); err != nil {
		return err
	}
	w.x.output = append(w.x.output, item)
	w.x.messageOpen = false
	return nil
}

// emitPreItems 补发网关侧已执行完的托管工具产出（image_generation_call）：图是在对话
// 开始前就出好的，added 用 in_progress 占位、done 带成品，与 OpenAI 的事件形状一致。
func (w *responsesWriter) emitPreItems() error {
	if w.meta == nil {
		return nil
	}
	for _, it := range w.meta.preItems {
		item, _ := it.(map[string]any)
		if item == nil {
			continue
		}
		idx := w.nextIdx()
		head := map[string]any{"id": item["id"], "type": item["type"], "status": "in_progress"}
		if err := w.emit("response.output_item.added", map[string]any{"output_index": idx, "item": head}); err != nil {
			return err
		}
		if item["type"] == "web_search_call" && item["status"] == "completed" {
			for _, stage := range []string{"in_progress", "searching", asString(item["status"])} {
				if err := w.emit("response.web_search_call."+stage, map[string]any{"output_index": idx, "item_id": item["id"]}); err != nil {
					return err
				}
			}
		}
		if err := w.emit("response.output_item.done", map[string]any{"output_index": idx, "item": item}); err != nil {
			return err
		}
		w.x.output = append(w.x.output, item)
	}
	return nil
}

func (w *responsesWriter) emitCompleted() error {
	if w.x.completed || w.x.failed {
		return nil
	}
	if w.archiving() && !w.store.beginDelivery(w.state.id) {
		return nil
	}
	// 上游把整轮预算花在思考上、正文与工具调用全空：说 response.completed 等于告诉
	// 客户端「模型想完了、没什么要说的」，Codex 这类 Agent 就此收尾，用户看到的是
	// 一条空回复、只能自己再催一句（线上高频形态；也是 issue #508 的同一判据）。
	// 这里改成 response.failed，客户端据自己的重试策略重来一次——与「只有思考没正文」
	// 是失败而非答案这一事实一致。
	// 判据与 hub 实现一致（wb_proxy.reasoning_only_response）：无正文、无工具调用、
	// 有思考、且不是 length 截断（截断走 incomplete，不抢占）。
	// 取证（默认关闭）：声明了工具、却只回了正文就收尾 —— 用户看到的是「说一句就停，
	// 要人喊继续」。这条形态的成因（模型自己选择、还是客户端 tool_choice、还是出站被
	// 改写）无法从元数据判断，抓一条真实正文与出站形态比在生产上试参数可靠。
	// 只在 WB2API_CAPTURE_DIR 设了目录时才写盘，且每个 tag 有硬上限（见 debugcap）。
	if debugcap.Enabled() && w.meta != nil && w.meta.toolsDeclared > 0 && len(w.x.toolOrder) == 0 {
		if text := strings.TrimSpace(w.x.messageText.String()); text != "" {
			debugcap.Capture("stop-no-toolcall", map[string]any{
				"time":            debugcap.Now(),
				"model":           w.x.model,
				"tools_declared":  w.meta.toolsDeclared,
				"tool_choice_set": w.meta.toolChoiceSet,
				"text_len":        len(text),
				"text":            text,
				"usage":           w.x.usage,
			})
		}
	}
	if w.reasoningOnlyNoOutput() {
		return w.emitFailed(map[string]any{
			"code":    "empty_reasoning_only",
			"type":    "upstream_error",
			"message": "upstream returned reasoning without output text; retry",
		})
	}
	w.x.completed = true
	typ, status := "response.completed", "completed"
	if w.x.status == "incomplete" {
		typ, status = "response.incomplete", "incomplete"
	}
	// output 不能是 nil：Go 的 nil 切片会序列化成 null，而 Responses 客户端
	// （CodeBuddy/Codex）拿到 completed 后会对 output 做 .map —— null 直接崩
	// （实测 "Cannot read properties of null (reading 'map')"）。空输出是合法
	// 响应（模型只思考不输出、或全部增量被上游吞掉），必须落成 []。
	output := w.x.output
	if output == nil {
		output = []any{}
	}
	resp := map[string]any{
		"id":         w.responseID(),
		"object":     "response",
		"status":     status,
		"created_at": w.x.createdAt,
		"model":      w.x.model,
		"output":     output,
	}
	if w.x.incompleteDetails != nil {
		resp["incomplete_details"] = w.x.incompleteDetails
	}
	if w.x.usage != nil {
		resp["usage"] = convertUsage(w.x.usage)
	}
	if err := w.emit(typ, map[string]any{"response": resp}); err != nil {
		w.discardRecord()
		return err
	}
	w.archive(resp, status)
	w.delivery.finish = status
	return nil
}

// reasoningOnlyNoOutput 本轮是否「只有思考、没有正文与工具调用」。
//
// 判据（与 hub 的 reasoning_only_response 同口径）：正文空、无工具调用、有思考、
// 且不是 finish_reason=length 的截断（截断走 incomplete，不能在这里抢成 failed，
// 否则客户端会把「额度用尽」误读成「上游故障」）。
//
// 另外，除 reasoning / message 外任何已发出的 output item 都算产出（排除法）：网关代执行的
// 托管工具（preItems 里的 image_generation_call）在对话开始前就交付、也已经扣费，模型随后
// 只想不说是正常收尾；判成 failed 会让客户端重试、把已扣费的图再出一遍。
func (w *responsesWriter) reasoningOnlyNoOutput() bool {
	if w.allowReasoningOnly || w.probeAnswer {
		return false
	}
	if w.x.status == "incomplete" {
		return false
	}
	if strings.TrimSpace(w.x.messageText.String()) != "" || w.x.refusal.Len() > 0 {
		return false
	}
	if len(w.x.toolOrder) > 0 {
		return false
	}
	for _, it := range w.x.output {
		if m, _ := it.(map[string]any); m != nil && m["type"] != "reasoning" && m["type"] != "message" {
			return false
		}
	}
	return strings.TrimSpace(w.x.reasoningText.String()) != ""
}

func (w *responsesWriter) emitFailed(errObj any) error {
	if w.x.failed {
		return nil
	}
	w.x.failed = true
	if errObj == nil {
		errObj = map[string]any{"message": "upstream error", "type": "api_error"}
	}
	// 失败不落库（只有成品存档才有 GET 价值），顺手清掉在途档案，别让 404 的地方堵着。
	w.discardRecord()
	if err := w.emit("response.failed", map[string]any{
		"response": map[string]any{
			"id":     w.responseID(),
			"object": "response",
			"status": "failed",
			"error":  errObj,
		},
	}); err != nil {
		return err
	}
	w.delivery.finish = "failed"
	return nil
}

// emitRaw 原样写一行 SSE（注释帧等无语义载荷）：不进事件序号、不改写内容，
// 只负责确保响应头已提交并 Flush。
func (w *responsesWriter) emitRaw(s string) error {
	if !w.hdrSent {
		h := w.Header()
		h.Set("Content-Type", "text/event-stream")
		h.Set("Cache-Control", "no-cache")
		h.Set("Connection", "keep-alive")
		w.hdrSent = true
		w.status = http.StatusOK
	}
	if _, err := io.WriteString(w.ResponseWriter, s); err != nil {
		return err
	}
	return flushProtocol(w.ResponseWriter)
}

func (w *responsesWriter) emit(typ string, payload map[string]any) error {
	if payload == nil {
		payload = map[string]any{}
	}
	payload["type"] = typ
	// ponytail: 当前 Responses wire 契约要求每个事件带递增 sequence_number（Codex 会读）。
	payload["sequence_number"] = w.x.seq
	w.x.seq++
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if !w.hdrSent {
		h := w.Header()
		h.Set("Content-Type", "text/event-stream")
		h.Set("Cache-Control", "no-cache")
		h.Set("Connection", "keep-alive")
		// ponytail: 不显式 WriteHeader——下面的 io.WriteString 会隐式提交 200。
		// 流式路径的 Flush（StreamHint 逐帧 flush）可能已先提交，再显式调用就是
		// net/http 的 "superfluous response.WriteHeader call" 噪音。
		w.hdrSent = true
		w.status = http.StatusOK
	}
	frame := "event: " + typ + "\ndata: " + string(raw) + "\n\n"
	if n, err := io.WriteString(w.ResponseWriter, frame); err != nil {
		return err
	} else if n != len(frame) {
		return io.ErrShortWrite
	}
	return flushProtocol(w.ResponseWriter)
}

// ─────────────────────── Responses 有状态：存储与请求态解析 ───────────────────────
//
// store=true / previous_response_id / GET,DELETE /v1/responses/{id} / cancel /
// input_items 的数据面。进程内 TTL 表，与 videoLedger 同口径（重启即丢、不跨副本）。
// 不做 Redis：历史只对同一客户端的下一轮请求有用，把整段对话常驻 Redis 要另加
// 序列化与体积上限；多副本部署时这里会 miss，按 404 明确报出来，不静默少一轮历史。
//
// 行为决定（别当 bug 改回去）：
//  1. store 只有显式 true 才落库（OpenAI 默认 true）。本网关不是托管存储，给所有
//     流量常驻一份完整对话会按会话数吃内存。
//  2. 续链默认落库；显式 store:false 只读上轮，不保存本轮。
//  3. /v1/responses 回给客户端的 id 是网关自己生成的 resp_<24 hex>。统一生成有两个硬
//     需求：cancel 要在上游第一个 chunk 到达前就有 id；上游 id 跨账号轮转时可能重复。
//  4. cancel 只取消在途响应（status=in_progress）；终态记录回 409
//     response_not_cancellable，不把真实完成的历史改写成 cancelled。
//  5. /v1/responses 是同步转发，store=true 的成品在回程（response.completed /
//     非流式 JSON）时写入；在此之前 GET 该 id 返回 404。

const (
	// responsesStoreTTL 存档寿命。OpenAI 是「约 30 天」，本仓按 24h 保活：agent 会话
	// 重放用不到更久，短 TTL 也限制泄漏面。
	responsesStoreTTL = 24 * time.Hour
	// responsesStoreMaxEntries / responsesStoreMaxBytes 进程内档案上限（双闸：条目数
	// + 总字节），防止长跑 agent 的会话把内存顶穿。
	responsesStoreMaxEntries = 512
	responsesStoreMaxBytes   = 64 << 20
	// responsesStoredMaxBytes 单条档案上限：input+response 超过就不落库（打 WARN）。
	// 落一条几十 MB 的对话没有意义，GET 也只会把网关的内存再放大一份。
	responsesStoredMaxBytes = 4 << 20
	// responsesReplayMaxBytes 展开 previous_response_id 时「历史+本轮」的上限，超过回
	// 413 payload_too_large（与仓库其余 413 同一错误码）。
	responsesReplayMaxBytes = 8 << 20
	// responsesChainMaxDepth previous_response_id 链最大回溯深度（防环、防超长链）。
	responsesChainMaxDepth = 64
	// responsesInputItemsDefault/Max input_items 分页缺省与上限。
	responsesInputItemsDefault = 20
	responsesInputItemsMax     = 100
)

// responsesState 请求阶段解析出的有状态语义。
//   - id：网关自己生成的 response id（cancel 需要在首个 chunk 前就有 id）。
//   - input：本轮 input 的 delta（不含 previous），落库后下一轮按链回放。
type responsesState struct {
	id      string
	prevID  string
	model   string
	enabled bool
	input   []any
}

// storedResponse 一条 Responses 档案。response 是回给客户端的成品对象（GET 原样
// 返回）；input 是本轮入站 input 的 delta，链式回放按 prevID 串起来。
type storedResponse struct {
	id       string
	prevID   string
	model    string
	input    []any
	response map[string]any
	hosted   []any
	status   string
	cancel   func()
	expires  time.Time
	size     int
}

type responsesStore struct {
	mu         sync.Mutex
	byID       map[string]*storedResponse
	bytes      int
	maxEntries int
	maxBytes   int
	now        func() time.Time
}

func newResponsesStore() *responsesStore {
	return &responsesStore{
		byID:       map[string]*storedResponse{},
		maxEntries: responsesStoreMaxEntries,
		maxBytes:   responsesStoreMaxBytes,
		now:        time.Now,
	}
}

// newResponseToken 24 位 hex；crypto/rand 失败时退回纳秒 base36（宁可 id 可预测，
// 也不能让请求因为随机源故障失败）。
func newResponseToken() string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	return hex.EncodeToString(b[:])
}

func newResponsesID() string { return "resp_" + newResponseToken() }

func jsonSize(v any) int {
	raw, err := json.Marshal(v)
	if err != nil {
		return 0
	}
	return len(raw)
}

// parseResponsesState 在转 Chat 之前解析 store / previous_response_id / input。
// 这两个键在 responsesToChat 里仍被丢掉（上游 Chat 不认识），历史在
// expandPreviousResponse 里展开。
func parseResponsesState(body []byte) (*responsesState, error) {
	var obj map[string]any
	if err := decodeRequestObject(body, &obj); err != nil {
		return nil, err
	}
	st := &responsesState{id: newResponsesID(), model: asString(obj["model"])}
	if prev, ok := obj["previous_response_id"].(string); ok {
		st.prevID = strings.TrimSpace(prev)
	} else if obj["previous_response_id"] != nil {
		return nil, errors.New("previous_response_id must be a string")
	}
	storeOn, storeSet := obj["store"].(bool)
	if !storeSet && obj["store"] != nil {
		return nil, errors.New("store must be a boolean")
	}
	st.enabled = storeOn || (!storeSet && st.prevID != "")
	cur, err := responsesInputDelta(obj["input"])
	if err != nil {
		return nil, err
	}
	st.input = cur
	return st, nil
}

var (
	errResponsesInputRequired  = errors.New("input is required when previous_response_id is set")
	errResponsesReplayTooLarge = errors.New("previous response history exceeds the replay limit")
	errResponsesPreviousGone   = errors.New("previous response not found or expired")
)

// responsesInputDelta 把 Responses 的 input（string 或 item 数组）规整成 item 数组，
// 并给缺 id 的入站项补稳定 id（GET /input_items 的 first_id/last_id 要用）。
func responsesInputDelta(in any) ([]any, error) {
	switch v := in.(type) {
	case nil:
		return nil, nil
	case string:
		if v == "" {
			return nil, nil
		}
		return normalizeInputItems([]any{map[string]any{
			"type": "message", "role": "user",
			"content": []any{map[string]any{"type": "input_text", "text": v}},
		}}), nil
	case []any:
		return normalizeInputItems(v), nil
	default:
		return nil, errors.New("input must be a string or an array")
	}
}

// normalizeInputItems 深拷一份并补 id：不修改调用方对象，避免给实际发给上游的
// body 引入调用方没声明的字段语义（convertInputItems 只读 type/role/content 等）。
func normalizeInputItems(items []any) []any {
	out := make([]any, 0, len(items))
	for _, raw := range items {
		item, ok := raw.(map[string]any)
		if !ok {
			out = append(out, raw)
			continue
		}
		cp := make(map[string]any, len(item)+1)
		for k, v := range item {
			cp[k] = v
		}
		if asString(cp["id"]) == "" {
			cp["id"] = inputItemID(asString(cp["type"]), asString(cp["role"]))
		}
		out = append(out, cp)
	}
	return out
}

// inputItemID 按 item 类型给稳定前缀；Responses 客户端把它当不透明串。
func inputItemID(typ, role string) string {
	prefix := "item_"
	switch typ {
	case "message", "":
		prefix = "msg_"
	case "function_call":
		prefix = "fc_"
	case "function_call_output":
		prefix = "fco_"
	case "custom_tool_call":
		prefix = "ctc_"
	case "custom_tool_call_output":
		prefix = "ctco_"
	case "reasoning":
		prefix = "rs_"
	}
	return prefix + newResponseToken()
}

// expandPreviousResponse 把 previous_response_id 指向的存档展开到本轮 input 前面：
// input = 历史（各轮 input/output）+ 本轮 input。展开后删除 previous_response_id，
// 剩下的转换仍走 responsesToChat（它本来就会丢掉这个键）。
func (h *Handler) expandPreviousResponse(st *responsesState, body []byte) ([]byte, error) {
	hist, size, ok := h.respStore.history(st.prevID)
	if !ok {
		// 不回放比回放空历史好：静默默认「没有前文」会让模型答非所问，客户端也看不出来。
		// 但要把可能的成因写进文案——过 24h TTL、单条超限没落库、多副本没命中同一个进程。
		return nil, fmt.Errorf("%w: %s（历史可能已过 24h TTL、超过单条 %dMB 未落库，或不在同一副本；请重发完整 input）",
			errResponsesPreviousGone, st.prevID, responsesStoredMaxBytes>>20)
	}
	if len(st.input) == 0 {
		return nil, errResponsesInputRequired
	}
	if size+jsonSize(st.input) > responsesReplayMaxBytes {
		return nil, errResponsesReplayTooLarge
	}
	var obj map[string]any
	if err := decodeRequestObject(body, &obj); err != nil {
		return nil, err
	}
	obj["input"] = append(append([]any{}, hist...), st.input...)
	delete(obj, "previous_response_id")
	return json.Marshal(obj)
}

// writeResponsesStateError 把请求态解析/回放的错误折成 OpenAI 形状的 HTTP 错误。
func writeResponsesStateError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errResponsesPreviousGone):
		writeOpenAIError(w, http.StatusNotFound, "previous_response_not_found", err.Error())
	case errors.Is(err, errResponsesInputRequired):
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request", err.Error())
	case errors.Is(err, errResponsesReplayTooLarge):
		// code 与全局 readBody 的 413 同口径（同一事实两种写法会让按 payload_too_large
		// 判定的客户端漏掉这一种）。
		writeOpenAIError(w, http.StatusRequestEntityTooLarge, "payload_too_large",
			"previous response history exceeds the replay limit")
	default:
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request", err.Error())
	}
}

// begin 登记在途响应。cancel 在首个 chunk 到达前就能生效。
// 返回 false = 单条 input 已超过 responsesStoredMaxBytes，不登记（本轮照常跑，只是
// 没有 GET/cancel/回放）。上限在登记时就判：等到 complete 才判，这条会先占着内存和
// GET 名额，evictLocked 还得为它挤掉别人的档案。
func (s *responsesStore) begin(rec *storedResponse) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gcLocked()
	size := jsonSize(rec.input)
	if size > responsesStoredMaxBytes {
		log.Printf("WARN: [responses] 在途档案 %dB 超过单条上限 %dB，不登记（id=%s）→ previous_response_id 会 404",
			size, responsesStoredMaxBytes, rec.id)
		return false
	}
	if old, ok := s.byID[rec.id]; ok {
		delete(s.byID, rec.id)
		s.bytes -= old.size
	}
	rec.status = "in_progress"
	rec.expires = s.now().Add(responsesStoreTTL)
	rec.size = size
	s.byID[rec.id] = rec
	s.bytes += rec.size
	s.evictLocked()
	return true
}

// 交付期间拒绝取消，但要等 JSON 写完或 SSE 终帧 Flush 成功才允许 GET 和续链。
func (s *responsesStore) beginDelivery(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := s.byID[id]
	if rec == nil {
		return true // 超限未登记或已被淘汰，仍正常交付。
	}
	if rec.status != "in_progress" {
		return false
	}
	rec.status = "delivering"
	rec.cancel = nil
	return true
}

// complete 落成品对象；已被 cancel 抢先置为 cancelled 时保留取消结果（取消先手赢，
// 不能把用户已经取消的响应事后改写成 completed）。
func (s *responsesStore) complete(id string, response map[string]any, status string) {
	s.completeWithHistory(id, response, status, nil)
}
func (s *responsesStore) completeWithHistory(id string, response map[string]any, status string, hosted []any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.byID[id]
	if !ok || rec.status == "cancelled" {
		return
	}
	size := jsonSize(rec.input) + jsonSize(response)
	if len(hosted) > 0 {
		size += jsonSize(hosted)
	}
	if size > responsesStoredMaxBytes {
		delete(s.byID, id)
		s.bytes -= rec.size
		log.Printf("WARN: [responses] 存档 %dB 超过上限 %dB，不落库（id=%s prev=%s）→ 后续 previous_response_id 会 404",
			size, responsesStoredMaxBytes, id, rec.prevID)
		return
	}
	s.bytes += size - rec.size
	rec.hosted = hosted
	rec.response, rec.status, rec.size = response, status, size
	rec.cancel = nil
	rec.expires = s.now().Add(responsesStoreTTL)
	s.evictLocked()
}

// discard 只清理未交付的档案，保留抢先取消的记录。
func (s *responsesStore) discard(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.byID[id]
	if !ok || (rec.status != "in_progress" && rec.status != "delivering") {
		return
	}
	delete(s.byID, id)
	s.bytes -= rec.size
}

func (s *responsesStore) isCancelled(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.byID[id]
	return ok && rec.status == "cancelled"
}

// body 返回成品对象的 JSON；在途/缺失/超限被拒的一律 miss（调用方回 404）。
func (s *responsesStore) body(id string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gcLocked()
	rec, ok := s.byID[id]
	if !ok || rec.response == nil {
		return nil, false
	}
	raw, err := json.Marshal(rec.response)
	if err != nil {
		return nil, false
	}
	return raw, true
}

func (s *responsesStore) delete(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.byID[id]
	if !ok {
		return false
	}
	delete(s.byID, id)
	s.bytes -= rec.size
	return true
}

// cancel 取消在途响应。ok=false = 没有这条档案；cancelled=false = 已是终态，调用方
// 按 409 拒绝，不把完成的历史改写成取消（与 OpenAI 对终态响应 cancel 的语义一致）。
func (s *responsesStore) cancel(id string) (response map[string]any, status string, ok, cancelled bool) {
	s.mu.Lock()
	rec, ok := s.byID[id]
	if !ok {
		s.mu.Unlock()
		return nil, "", false, false
	}
	status = rec.status
	if status != "in_progress" {
		response = rec.response
		s.mu.Unlock()
		return response, status, true, status == "cancelled"
	}
	fn := rec.cancel
	rec.status = "cancelled"
	rec.cancel = nil
	if rec.response == nil {
		rec.response = map[string]any{
			"id":     id,
			"object": "response",
			"status": "cancelled",
		}
		if rec.model != "" {
			rec.response["model"] = rec.model
		}
	} else {
		rec.response["status"] = "cancelled"
	}
	markItemsCancelled(rec.response)
	response = rec.response
	s.mu.Unlock()
	if fn != nil {
		fn()
	}
	return response, "cancelled", true, true
}

// markItemsCancelled 只把未结束的 item 标 cancelled；已完成的 item 保留自己的状态，
// 档案仍能说明上游实际产出了什么。
func markItemsCancelled(response map[string]any) {
	if response == nil {
		return
	}
	items, _ := response["output"].([]any)
	for _, raw := range items {
		item, _ := raw.(map[string]any)
		if item == nil {
			continue
		}
		switch asString(item["status"]) {
		case "", "in_progress", "queued":
			item["status"] = "cancelled"
		}
	}
}

// chainLocked 从 id 往回走到根（最新→最老）。任一环缺失、成环或超过深度上限都算
// miss：回放少一轮就是「模型只看到最后一轮」的错答，不能默许。
func (s *responsesStore) chainLocked(id string) ([]*storedResponse, bool) {
	var chain []*storedResponse
	seen := map[string]bool{}
	for cur := strings.TrimSpace(id); cur != ""; {
		if seen[cur] || len(chain) >= responsesChainMaxDepth {
			return nil, false
		}
		seen[cur] = true
		rec, ok := s.byID[cur]
		if !ok {
			return nil, false
		}
		chain = append(chain, rec)
		cur = rec.prevID
	}
	if len(chain) == 0 {
		return nil, false
	}
	return chain, true
}

// history 返回「最早一轮 input/output → 最新一轮 input/output」的扁平项列表，
// 以及这些档案的字节数（回放体积上限用）。
func (s *responsesStore) history(id string) ([]any, int, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gcLocked()
	chain, ok := s.chainLocked(id)
	if !ok {
		return nil, 0, false
	}
	items, size := []any{}, 0
	for i := len(chain) - 1; i >= 0; i-- {
		rec := chain[i]
		if rec.status != "completed" && rec.status != "incomplete" {
			return nil, 0, false
		}
		items = append(items, rec.input...)
		items = append(items, rec.hosted...)
		if out, ok := rec.response["output"].([]any); ok {
			var hasReasoning, hasAssistant bool
			for _, raw := range out {
				// Truncated calls are diagnostic shells, never replayable assistant actions.
				item, _ := raw.(map[string]any)
				if item["status"] == "incomplete" && (item["type"] == "function_call" || item["type"] == "custom_tool_call") {
					continue
				}
				if item["type"] == "reasoning" {
					text, valid := reasoningItemText(item)
					hasReasoning = hasReasoning || (valid && text != "")
				}
				hasAssistant = hasAssistant || reasoningStartsAssistant(item)
				items = append(items, raw)
			}
			// Only archived model output proves an independent reasoning-only turn.
			if hasReasoning && !hasAssistant {
				items = append(items, map[string]any{"role": "assistant", "content": ""})
			}
		}
		size += rec.size
	}
	return items, size, true
}

// inputItems 该 response 实际看到的 input（沿链展开，只含各轮 input 不含 output），
// 供 GET /v1/responses/{id}/input_items 分页返回。
func (s *responsesStore) inputItems(id string) ([]any, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gcLocked()
	chain, ok := s.chainLocked(id)
	if !ok {
		return nil, false
	}
	items := []any{}
	for i := len(chain) - 1; i >= 0; i-- {
		items = append(items, chain[i].input...)
	}
	return items, true
}

// gcLocked 清掉过期档案（惰性：读路径顺带做，没有后台 goroutine）。
func (s *responsesStore) gcLocked() {
	now := s.now()
	for id, rec := range s.byID {
		if now.After(rec.expires) {
			delete(s.byID, id)
			s.bytes -= rec.size
		}
	}
}

// evictLocked 超条目数或总字节时按最早过期优先淘汰（数据面无持久价值，丢了就 404）。
func (s *responsesStore) evictLocked() {
	for len(s.byID) > s.maxEntries || s.bytes > s.maxBytes {
		var oldestID string
		var oldest time.Time
		for id, rec := range s.byID {
			if oldestID == "" || rec.expires.Before(oldest) {
				oldestID, oldest = id, rec.expires
			}
		}
		if oldestID == "" {
			return
		}
		s.bytes -= s.byID[oldestID].size
		delete(s.byID, oldestID)
	}
}

// ───────────────────────── 子资源端点（GET/DELETE/cancel/items） ─────────────────────────

// responsesGet GET /v1/responses/{response_id}：返回存档成品；在途/过期/未落库一律 404。
func (h *Handler) responsesGet(w http.ResponseWriter, r *http.Request) {
	raw, ok := h.respStore.body(r.PathValue("response_id"))
	if !ok {
		writeOpenAIError(w, http.StatusNotFound, "response_not_found", "response not found or expired")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

// responsesDelete DELETE /v1/responses/{response_id}：删档不删账单（回程已记账）。
func (h *Handler) responsesDelete(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("response_id")
	if !h.respStore.delete(id) {
		writeOpenAIError(w, http.StatusNotFound, "response_not_found", "response not found or expired")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"id":      id,
		"object":  "response.deleted",
		"deleted": true,
	})
}

// responsesCancel POST /v1/responses/{response_id}/cancel：只取消在途响应；终态回 409。
func (h *Handler) responsesCancel(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("response_id")
	resp, status, ok, cancelled := h.respStore.cancel(id)
	if !ok {
		writeOpenAIError(w, http.StatusNotFound, "response_not_found", "response not found or expired")
		return
	}
	if !cancelled {
		writeOpenAIError(w, http.StatusConflict, "response_not_cancellable",
			"response "+id+" is already "+status+" and cannot be cancelled")
		return
	}
	if resp == nil {
		resp = map[string]any{"id": id, "object": "response", "status": "cancelled"}
	}
	writeJSON(w, http.StatusOK, resp)
}

// responsesInputItems GET /v1/responses/{response_id}/input_items：分页返回该响应看到的
// input 项（链式请求含上游各轮）。limit 缺省 20、上限 100；after 按 item id 续页。
func (h *Handler) responsesInputItems(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("response_id")
	items, ok := h.respStore.inputItems(id)
	if !ok {
		writeOpenAIError(w, http.StatusNotFound, "response_not_found", "response not found or expired")
		return
	}
	if r.URL.Query().Get("order") == "desc" {
		for i, j := 0, len(items)-1; i < j; i, j = i+1, j-1 {
			items[i], items[j] = items[j], items[i]
		}
	}
	limit := responsesInputItemsDefault
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			limit = n
		}
	}
	if limit > responsesInputItemsMax {
		limit = responsesInputItemsMax
	}
	start := 0
	if after := r.URL.Query().Get("after"); after != "" {
		for i, it := range items {
			if item, _ := it.(map[string]any); item != nil && asString(item["id"]) == after {
				start = i + 1
				break
			}
		}
	}
	page := items[start:]
	hasMore := len(page) > limit
	if hasMore {
		page = page[:limit]
	}
	if page == nil {
		page = []any{}
	}
	first, last := "", ""
	if len(page) > 0 {
		first, last = itemIDOf(page[0]), itemIDOf(page[len(page)-1])
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"object":   "list",
		"data":     page,
		"first_id": first,
		"last_id":  last,
		"has_more": hasMore,
	})
}

func itemIDOf(v any) string {
	if m, _ := v.(map[string]any); m != nil {
		return asString(m["id"])
	}
	return ""
}
