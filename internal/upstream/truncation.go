// truncation.go 工具调用的残缺参数检测（吸收参考仓库 sse.ts:158-167
// isTruncatedArguments 语义）。
//
// 背景：SSE 流被截断（连接中断 / finish_reason==length）时，工具调用的 arguments
// 会只剩半截 JSON。此时网关若把脏参数原样交给客户端，客户端解析会报非法 JSON 并卡死会话。
// 参考仓库的处置是丢弃残缺调用并触发重试（报告 max-tokens），而非补成 {} 伪造合法外观。
//
// 关键区分：只把「非空但无法解析」视为截断。空串是合法的无参数工具；能解析但类型不对
// （标量 / 数组）属于模型输出错误，交给客户端 schema 校验回传即可，不在此判定。
package upstream

import (
	"encoding/json"
	"log"
	"sort"
	"strings"
)

// isTruncatedArguments 判定工具参数字符串是否因分片丢失而残缺（区别于「该工具本就无参数」）。
//   - 空串 / 纯空白 → false（合法无参工具）；
//   - 非空但 JSON 解析失败 → true（截断）；
//   - 能解析（含 null/标量/数组等任何合法 JSON）→ false。
func isTruncatedArguments(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return false
	}
	return !json.Valid([]byte(trimmed))
}

func completeArguments(calls []map[string]any) bool {
	for _, call := range calls {
		fn, _ := call["function"].(map[string]any)
		args, _ := fn["arguments"].(string)
		if isTruncatedArguments(args) {
			return false
		}
	}
	return true
}

// ToolValidation belongs to one upstream response. Nil names leave native calls
// unrestricted; an empty non-nil set denies all (including hosted final turns).
type ToolValidation struct {
	names       map[string]bool
	single      bool
	Rejected    bool
	Interrupted bool // Aggregate saw an error or unterminated EOF, not an ordinary output limit.
}

func NewToolValidation(names map[string]bool, choice any, single, hosted bool) *ToolValidation {
	name, ok := chatToolChoice(choice)
	switch {
	case hosted || !ok || name == "none":
		names = map[string]bool{}
	case name != "" && name != "auto" && name != "required":
		names = map[string]bool{name: names[name]}
	}
	return &ToolValidation{names: names, single: single}
}

// Keep only tool data. Index wins, then id, then the most recent call for
// unindexed argument continuations. Never let a later fragment change identity.
type toolBatch struct {
	calls       map[int]*toolCallParts
	ids         map[string]int
	next, last  int
	invalid     bool
	mixedChoice bool // Only veto tools, never ordinary text.
}

type toolCallParts struct {
	id, typ, name string
	args          strings.Builder
}

func (b *toolBatch) seen() bool { return b.invalid || len(b.calls) > 0 }

func hasLegacyCall(raw any) bool {
	fc, ok := raw.(map[string]any)
	if !ok {
		return raw != nil && raw != ""
	}
	return (fc["name"] != nil && fc["name"] != "") || (fc["arguments"] != nil && fc["arguments"] != "")
}

func (b *toolBatch) collect(c map[string]any, finished bool, choiceCount int, validate bool) {
	if validate {
		if idx, present := c["index"]; choiceCount != 1 || present && idx != float64(0) && idx != 0 {
			b.mixedChoice = true
		}
		if c["finish_reason"] == "function_call" {
			b.invalid = true
		}
	}
	if fr, _ := c["finish_reason"].(string); finished && fr != "" && b.seen() {
		b.invalid = true
	}
	for _, key := range []string{"delta", "message"} {
		d, _ := c[key].(map[string]any)
		if validate && hasLegacyCall(d["function_call"]) {
			delete(d, "function_call")
			b.invalid = true
		}
		raw := d["tool_calls"]
		if raw == nil {
			continue
		}
		delete(d, "tool_calls")
		calls, ok := raw.([]any)
		if !ok || (finished && len(calls) > 0) {
			b.invalid = true
			continue
		}
		for _, rawCall := range calls {
			tc, ok := rawCall.(map[string]any)
			if !ok || !b.add(tc) {
				b.invalid = true
			}
		}
	}
}

func (b *toolBatch) add(tc map[string]any) bool {
	if b.calls == nil {
		b.calls = make(map[int]*toolCallParts)
		b.ids = make(map[string]int)
	}
	id, _ := tc["id"].(string)
	prev, known := b.ids[id]
	idx := b.last
	if raw, exists := tc["index"]; exists {
		n, ok := raw.(float64)
		if !ok || n < 0 || float64(int(n)) != n {
			return false
		}
		idx = int(n)
	} else if known {
		idx = prev
	} else if id != "" || len(b.calls) == 0 {
		for b.calls[b.next] != nil {
			b.next++
		}
		idx = b.next
	}
	b.last = idx
	call := b.calls[idx]
	if call == nil {
		call = new(toolCallParts)
		b.calls[idx] = call
	}
	if id != "" {
		if known && prev != idx || call.id != "" && call.id != id {
			return false
		}
		call.id = id
		b.ids[id] = idx
	}
	fn, _ := tc["function"].(map[string]any)
	if tc["function"] != nil && fn == nil {
		return false
	}
	if typ, _ := tc["type"].(string); typ != "" {
		if typ != "function" {
			return false
		}
		call.typ = typ
	}
	if name, _ := fn["name"].(string); name != "" {
		if call.name != "" && call.name != name {
			return false
		}
		call.name = name
	}
	if raw := fn["arguments"]; raw != nil {
		args, ok := raw.(string)
		if !ok {
			return false
		}
		call.args.WriteString(args)
	}
	return true
}

func (b *toolBatch) complete(v *ToolValidation, finish string) []map[string]any {
	valid := !b.invalid && !b.mixedChoice && (finish == "tool_calls" || finish == "stop")
	indices := make([]int, 0, len(b.calls))
	for idx := range b.calls {
		indices = append(indices, idx)
	}
	sort.Ints(indices)
	calls := make([]map[string]any, 0, len(indices))
	for _, idx := range indices {
		parts := b.calls[idx]
		name := parts.name
		fn := map[string]any{"name": name, "arguments": parts.args.String()}
		call := map[string]any{"index": idx, "function": fn}
		if parts.id != "" {
			call["id"] = parts.id
		}
		if parts.typ != "" {
			call["type"] = parts.typ
		}
		if v != nil {
			if name == "" {
				log.Printf("WARN: [upstream] 上游给了工具调用但缺函数名（idx=%d）→ 拒绝整批调用", idx)
				valid = false
			}
			if v.names != nil && !v.names[name] || v.single && len(indices) > 1 {
				valid = false
			}
		}
		calls = append(calls, call)
	}
	if !valid || !completeArguments(calls) {
		if v != nil {
			v.Rejected = true
		}
		return nil
	}
	return calls
}
