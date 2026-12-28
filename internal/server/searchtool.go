// Hosted search: keep the model's assistant turn and pair every call with tool data.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/misakano7545/workbuddy2api-panel/internal/auth"
	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
	"github.com/misakano7545/workbuddy2api-panel/internal/upstream"
)

const (
	// webSearchToolName 官方服务端工具的固定名（客户端声明里也用它）。
	webSearchToolName = "web_search"
	// webSearchMaxUses 客户端未给 max_uses 时的检索次数上限（延迟优先：每轮都是一次
	// 完整上游调用 + 一次检索，Claude Code 自己也会给 max_uses）。
	webSearchMaxUses = 3
)

// serverSearchTool 客户端声明且本网关有执行器的服务端工具。
type serverSearchTool struct {
	Name    string
	MaxUses int
}

// toolProbeFunction 服务端工具声明 → 上游认的 function 工具（模型据此自己写参数：
// web_search 的检索词、image_generation 的提示词）。
func toolProbeFunction(name string) map[string]any {
	param, desc := "query", "Search query"
	if name == imageToolName {
		param, desc = "prompt", "Detailed visual prompt for the image"
	}
	return map[string]any{"type": "function", "function": map[string]any{
		"name":        name,
		"description": probeFunctionDescription(name),
		"parameters": map[string]any{
			"type": "object",
			"properties": map[string]any{
				param: map[string]any{"type": "string", "description": desc},
			},
			"required":             []string{param},
			"additionalProperties": false,
		},
	}}
}

type probeResponse struct {
	resp, message map[string]any
	uid, nick     string
	meta          upstream.ChatMeta
	started       time.Time
}

// A probe can finish the turn, including after one or more tool results.
type hostedResult struct {
	body   []byte // only the paired history, never the final answer
	items  []any
	answer *probeResponse
}

type hostedAugment func(context.Context, []byte, string) (hostedResult, error)
type hostedMetaKey struct{}
type hostedMeta struct {
	chat      upstream.ChatMeta
	stickyUID string
	stat      *chatStat
}

func (h *Handler) hostedByteLimit() int64 {
	if n := h.cfg.Shape.MaxBytes; n > 0 {
		return min(n, h.maxPayload())
	}
	return h.maxPayload()
}

func (h *Handler) hostedBody(obj map[string]any, msgs []any) ([]byte, error) {
	obj["messages"] = msgs
	b, err := json.Marshal(obj)
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > h.maxPayload() || h.cfg.Shape.overBudget(b) {
		return nil, upstream.ErrChatTooLarge
	}
	return b, nil
}

// Before an external action, include the next declaration (if any) and all wire metadata.
func (h *Handler) hostedReceipt(obj map[string]any, msgs []any, realm string, probe *probeResponse, moreSearch bool) ([]byte, error) {
	if moreSearch {
		obj = maps.Clone(obj)
		obj["model"], obj["tools"], obj["stream"] = probe.meta.Model, []any{toolProbeFunction(webSearchToolName)}, false
	}
	b, err := h.hostedBody(obj, msgs)
	if err != nil {
		return nil, err
	}
	_, _, _, err = h.cfg.Upstream.PrepareChatRequest(b, realm, probe.uid, probe.meta)
	return b, err
}

func (h *Handler) searchAugment(ctx context.Context, chat []byte, realm string, tool serverSearchTool) (hostedResult, error) {
	if tool.Name != webSearchToolName || !chatBehavior(ctx).Policy.Allows(livecfg.HostedSearch) {
		return hostedResult{}, errors.New("hosted search not authorized")
	}
	var obj map[string]any
	if err := decodeRequestObject(chat, &obj); err != nil {
		return hostedResult{}, err
	}
	msgs, _ := obj["messages"].([]any)
	limit := tool.MaxUses
	if limit < 0 || limit > webSearchMaxUses {
		return hostedResult{}, errors.New("invalid web_search max_uses")
	}
	if limit == 0 {
		limit = webSearchMaxUses
	}
	var out hostedResult
	var done []searchDone
	for len(done) < limit {
		calls, probe, bare, err := h.hostedProbe(ctx, obj, msgs, realm, tool.Name)
		if err != nil {
			return hostedResult{}, err
		}
		if len(calls) == 0 {
			out.answer = probe
			break
		}
		if len(calls) > limit-len(done) {
			return hostedResult{}, errors.New("web_search batch exceeds max_uses")
		}
		if obj["tool_choice"] != "auto" {
			delete(obj, "tool_choice")
		}
		// Reserve the whole batch's pairing overhead before the first search.
		msgs = append(msgs, probe.message)
		base := len(msgs)
		// Even an empty result has a prefix; the failure receipt is longer.
		minimum := formatSearchResults(upstream.SearchResponse{})
		for _, c := range calls {
			msgs = append(msgs, toolResultMsg(c.ID, minimum))
		}
		moreSearch := len(done)+len(calls) < limit
		for i, c := range calls {
			if err := ctx.Err(); err != nil {
				return hostedResult{}, err
			}
			if _, err := h.hostedReceipt(obj, msgs, realm, probe, moreSearch); err != nil {
				return hostedResult{}, err
			}
			text, results := h.searchText(ctx, realm, bare, c.Query)
			if err := ctx.Err(); err != nil {
				return hostedResult{}, err
			}
			msgs[base+i] = toolResultMsg(c.ID, text)
			done = append(done, searchDone{searchCall: c, Results: results})
		}
		out.body, err = h.hostedBody(obj, msgs)
		if err != nil {
			return hostedResult{}, err
		}
	}
	out.items = searchPrelude(tool.Name, done)
	return out, nil
}

// probeFunctionDescription 探测工具的描述：两种托管工具各一句，模型才知道该写什么参数。
func probeFunctionDescription(name string) string {
	if name == imageToolName {
		return "Generate one image from a detailed text prompt. Call it whenever the user " +
			"asks for a picture, poster, illustration or photo; write a self-contained " +
			"visual prompt (subject, style, composition, colors)."
	}
	return "Search the public web for up-to-date information. Returns web pages with " +
		"title, url and snippet. Use it when the answer depends on recent or external facts."
}

// hostedProbe 一轮「让模型自己写参数」的非流式探测：把托管工具声明成 function 送上去，
// 取回它对本工具的调用（web_search / image_generation 共用）。err 非 nil 表示探测失败，
// calls 为空且无错误表示模型这一轮没打算用该工具。
func (h *Handler) hostedProbe(ctx context.Context, obj map[string]any, msgs []any, realm, toolName string) (calls []searchCall, result *probeResponse, bare string, err error) {
	// realm 前缀是网关侧路由协议：出站与选号一律用裸模型名（与 chat 路径同一口径，
	// 否则上游对带前缀的名字回 11102「model ... service info not found」）。
	_, bare = resolveModel(asString(obj["model"]))
	if err := ctx.Err(); err != nil {
		return nil, nil, bare, err
	}
	if (toolName != webSearchToolName && toolName != imageToolName) || len(msgs) == 0 || !upstream.ValidChatHistory(msgs) {
		return nil, nil, bare, errors.New("invalid hosted tool request")
	}
	if tools := anySlice(obj["tools"]); obj["tools"] != nil && (tools == nil || len(tools) > 0) || obj["functions"] != nil {
		return nil, nil, bare, errors.New("invalid or mixed hosted tool request")
	}
	policy := chatBehavior(ctx).Policy
	if toolName == webSearchToolName && !policy.Allows(livecfg.HostedSearch) || toolName == imageToolName && !policy.Allows(livecfg.HostedImage) {
		return nil, nil, bare, errors.New("hosted tool not authorized")
	}
	probe := maps.Clone(obj)
	probe["model"], probe["tools"], probe["stream"] = bare, []any{toolProbeFunction(toolName)}, false
	if choice, set := obj["tool_choice"]; set && choice != "auto" && choice != "required" {
		m, _ := choice.(map[string]any)
		fn, _ := m["function"].(map[string]any)
		switch {
		case m["type"] == toolName && len(m) == 1:
			probe["tool_choice"] = map[string]any{"type": "function", "function": map[string]any{"name": toolName}}
		case m["type"] == "function" && len(m) == 2 && len(fn) == 1 && fn["name"] == toolName:
		default:
			return nil, nil, bare, errors.New("tool_choice does not authorize hosted tool")
		}
	}
	parallel, ok := obj["parallel_tool_calls"].(bool)
	if !ok && obj["parallel_tool_calls"] != nil {
		return nil, nil, bare, errors.New("invalid parallel_tool_calls")
	}
	pb, err := h.hostedBody(probe, msgs)
	if err != nil {
		return nil, nil, bare, err
	}
	result, err = h.probeOnce(ctx, realm, bare, toolName, pb)
	if err != nil {
		return nil, nil, bare, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, bare, err
	}
	calls, err = toolCalls(result.message, toolName, msgs)
	if err != nil {
		return nil, nil, bare, err
	}
	if len(calls) > 1 && ok && !parallel {
		return nil, nil, bare, errors.New("parallel hosted calls denied")
	}
	if len(calls) == 0 && obj["tool_choice"] != nil && obj["tool_choice"] != "auto" {
		return nil, nil, bare, errors.New("required hosted call missing")
	}
	return calls, result, bare, nil
}

// toolResultMsg 探测轮里的一条工具结果（回填给模型看的那一半）。
func toolResultMsg(callID, text string) map[string]any {
	return map[string]any{"role": "tool", "tool_call_id": callID, "content": text}
}

// A nil Results slice denotes failure, a non-nil empty slice a successful miss.
type searchDone struct {
	searchCall
	Results []upstream.SearchResult
}

// searchPrelude 组装 Anthropic 的服务端工具块：每次检索一对
// server_tool_use（模型发起）+ web_search_tool_result（网关执行结果）。
// 失败也配对回报，不能伪装成无命中。
//
// web_search_result 的字段必须补齐（见 webSearchResult）：官方响应里
// encrypted_content 是**必填字符串**（官方 SDK 的 WebSearchResultBlock 把它写成
// encrypted_content: string，无 ?），page_age 是**可空**（string | null）。
// 少给 encrypted_content，整条结果块在客户端解析阶段就被判非法，表现为
// 「联网搜索这次调用直接失败」——比缺内容严重得多。
func searchPrelude(name string, done []searchDone) []any {
	if len(done) == 0 {
		return nil
	}
	out := make([]any, 0, 2*len(done))
	for _, d := range done {
		id := d.ID
		out = append(out, map[string]any{
			"type": "server_tool_use", "id": id, "name": name,
			"input": map[string]any{"query": d.Query},
		})
		var content any = map[string]any{"type": "web_search_tool_result_error", "error_code": "unavailable"}
		if d.Results != nil {
			items := make([]any, 0, len(d.Results))
			for _, r := range d.Results {
				items = append(items, webSearchResult(r))
			}
			content = items
		}
		out = append(out, map[string]any{
			"type": "web_search_tool_result", "tool_use_id": id, "content": content,
		})
	}
	return out
}

// searchCall 模型要的一次检索。
type searchCall struct{ ID, Query string }

// webSearchResult 单条检索结果 → Anthropic 的 web_search_result 块。
//
// 字段纪律（照官方 /v1/messages + web_search 的响应实况，也与官方 SDK 的
// WebSearchResultBlock 一一对应）：
//   - type/url/title：原样带；
//   - encrypted_content：**必填 string**（SDK 类型无 ?），官方拿它做多轮引用回传
//     校验（官方文档：缺了或被改过，把结果回传的后续请求会 400）。网关的检索结果
//     来自官方 agenttool 明文，没有可回传的密文，故给空串——「不加密的空内容」
//     在协议上是合法值。**不能省略**：客户端 schema 是 required，缺字段会让
//     整条 web_search_tool_result 块判非法、本次联网调用直接失败；
//   - page_age：可空（SDK 类型是 string | null，客户端 schema 为 nullish）。上游
//     agenttool 不提供该信息，故显式给 null —— 与官方对「未知更新时间」的回法一致，
//     也让出站块形状固定、便于排查。
func webSearchResult(r upstream.SearchResult) map[string]any {
	return map[string]any{
		"type":              "web_search_result",
		"url":               r.URL,
		"title":             r.Title,
		"encrypted_content": "",
		"page_age":          nil,
	}
}

// Validate the entire batch before dispatching even the first call.
func toolCalls(msg map[string]any, name string, history []any) ([]searchCall, error) {
	seen := map[string]bool{}
	for _, raw := range history {
		m, _ := raw.(map[string]any)
		if id, ok := m["tool_call_id"].(string); ok {
			seen[id] = true
		}
	}
	param := "query"
	if name == imageToolName {
		param = "prompt"
	}
	var out []searchCall
	for i, t := range anySlice(msg["tool_calls"]) {
		m, _ := t.(map[string]any)
		id, _ := m["id"].(string)
		fn, _ := m["function"].(map[string]any)
		if id == "" || strings.TrimSpace(id) != id || seen[id] || m["index"] != i || m["type"] != "function" || fn["name"] != name {
			return nil, errors.New("invalid hosted tool call")
		}
		seen[id] = true
		// Read exactly one property, rejecting duplicate keys as well as aliases.
		raw, _ := fn["arguments"].(string)
		dec := json.NewDecoder(strings.NewReader(raw))
		open, _ := dec.Token()
		key, _ := dec.Token()
		var q string
		if open != json.Delim('{') || key != param || dec.Decode(&q) != nil || strings.TrimSpace(q) == "" || dec.More() || !json.Valid([]byte(raw)) {
			return nil, errors.New("invalid hosted tool arguments")
		}
		out = append(out, searchCall{ID: id, Query: q})
	}
	return out, nil
}

// anySlice 归一上游给的数组形态：Aggregate 的 tool_calls 是 []map[string]any
// （直接构造），而经 JSON 往返的是 []any——两种都要能遍历。
func anySlice(v any) []any {
	switch s := v.(type) {
	case []any:
		return s
	case []map[string]any:
		out := make([]any, 0, len(s))
		for _, m := range s {
			out = append(out, m)
		}
		return out
	}
	return nil
}

// The lease covers the transport and response body, not the next hosted operation.
func (h *Handler) acquireHosted(realm, model, stickyUID string, cost float64) *auth.Auth {
	excluded := h.cfg.ModelLimits.ExcludedAccounts(realm, model)
	if stickyUID != "" && !excluded[stickyUID] {
		a := h.cfg.Pool.PickByUIDForModel(stickyUID, model)
		if a != nil && a.Realm() == realm && h.cfg.Pool.Acquire(a.UID) {
			return a
		}
	}
	a := h.cfg.Pool.PickExcludingForRealmCost(excluded, model, realm, cost)
	if a == nil || !h.cfg.Pool.Acquire(a.UID) {
		return nil
	}
	return a
}

func (h *Handler) probeOnce(ctx context.Context, realm, model, toolName string, body []byte) (*probeResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	route, _ := ctx.Value(hostedMetaKey{}).(hostedMeta)
	a := h.acquireHosted(realm, model, route.stickyUID, 0)
	if a == nil {
		return nil, fmt.Errorf("没有可用的 %s 账号", realm)
	}
	defer h.cfg.Pool.Release(a.UID)
	started := time.Now()
	meta := route.chat
	if meta.Behavior == nil {
		meta.Behavior = chatBehavior(ctx)
		meta.MaxPreparedBytes = h.hostedByteLimit()
	}
	meta.AgentType, meta.Model = upstream.AgentTypeAuxiliary, model
	reason := "hosted_search"
	if toolName == imageToolName {
		reason = "hosted_image"
	}
	meta = route.stat.segmentMeta(meta, "probe", reason)
	rc, status, _, err := h.cfg.Upstream.ChatStreamContext(ctx, a, body, "", meta, nil)
	if err != nil {
		var ue *upstream.Error
		if errors.As(err, &ue) {
			h.applyErrorPolicy(a.UID, ue.Kind, ue.Msg, model, ue)
		}
		return nil, err
	}
	if rc == nil {
		return nil, fmt.Errorf("hosted probe failed: HTTP %d", status)
	}
	defer rc.Close()
	obj, err := upstream.AggregateHostedProbe(rc)
	if err != nil {
		return nil, err
	}
	msg, err := firstChoiceMessage(obj)
	if err != nil {
		return nil, err
	}
	return &probeResponse{resp: obj, message: msg, uid: a.UID, nick: a.Nickname, meta: meta, started: started}, nil
}

func firstChoiceMessage(obj map[string]any) (map[string]any, error) {
	ch, _ := obj["choices"].([]any)
	if len(ch) != 1 {
		return nil, errors.New("expected one hosted probe choice")
	}
	c, _ := ch[0].(map[string]any)
	m, _ := c["message"].(map[string]any)
	if m["role"] != "assistant" {
		return nil, errors.New("invalid hosted probe role")
	}
	if m["tool_calls"] != nil {
		calls := anySlice(m["tool_calls"])
		if len(calls) == 0 || c["finish_reason"] != "tool_calls" {
			return nil, errors.New("invalid hosted tool batch")
		}
		m["tool_calls"] = calls
	} else {
		switch c["finish_reason"] {
		case "stop", "length", "max_tokens", "content_filter":
		default:
			return nil, errors.New("invalid hosted probe terminal")
		}
	}
	return m, nil
}

// Never put upstream error bodies (possibly containing credentials) in tool history.
func (h *Handler) searchText(ctx context.Context, realm, model, query string) (string, []upstream.SearchResult) {
	const failure = "检索失败（上游检索接口不可用）。"
	a := h.acquireHosted(realm, model, "", 0)
	if a == nil {
		return failure, nil
	}
	defer h.cfg.Pool.Release(a.UID)
	route, _ := ctx.Value(hostedMetaKey{}).(hostedMeta)
	ctx = upstream.WithHostedToolObserver(ctx, route.stat.noteHostedTool)
	raw, err := h.cfg.Upstream.Search(ctx, a, query, upstream.WebSearchDefaultMaxResults)
	if err != nil {
		var ue *upstream.Error
		if errors.As(err, &ue) {
			h.applyErrorPolicy(a.UID, ue.Kind, ue.Msg, model, ue)
		}
		return failure, nil
	}
	var rs upstream.SearchResponse
	if err := json.Unmarshal(raw, &rs); err != nil || rs.Results == nil {
		return failure, nil
	}
	return formatSearchResults(rs), rs.Results
}

// formatSearchResults 检索结果 → 注入文本（URL 必带：模型要靠它引用来源）。
func formatSearchResults(rs upstream.SearchResponse) string {
	var b strings.Builder
	fmt.Fprintf(&b, "检索「%s」的结果：", rs.Query)
	for i, r := range rs.Results {
		fmt.Fprintf(&b, "\n%d. %s\n   %s\n   %s", i+1, r.Title, r.URL, r.Snippet)
	}
	return b.String()
}
