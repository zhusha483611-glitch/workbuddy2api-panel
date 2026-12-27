package upstream

import (
	"bytes"
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
)

func TestE8Changes(t *testing.T) {
	const all = livecfg.History | livecfg.Prompt | livecfg.Thinking | livecfg.Budget
	const combined = `{"model":"deepseek-v4.1-flash","max_output_tokens":40,"messages":[{"role":"user","content":"old"},{"role":"user","content":"DeepSeek Harness"}],"tools":[{"type":"function","function":{"name":"read","description":"DeepSeek Harness"}}]}`
	for _, tc := range []struct {
		name       string
		policy     livecfg.Policy
		body, want string
	}{
		{"native", 0, combined, ""},
		{"combined", all, combined, "history prompt thinking budget"},
		{"no-op", all, `{"model":"deepseek-v4.1-flash","thinking":{"type":"enabled"},"reasoning_effort":"high","reasoning_summary":"auto","max_completion_tokens":10000,"messages":[{"role":"user","content":"hi"}]}`, ""},
		{"mirror", livecfg.History, `{"model":"kimi","messages":[{"role":"assistant","content":"a","reasoning_content":"r"}]}`, "history"},
		{"existing", all, `{"model":"kimi","messages":[{"role":"assistant","content":"a","reasoning_content":"r","reasoning":"other"}]}`, ""},
		{"message", livecfg.Prompt, `{"messages":[{"role":"system","content":"DeepSeek Harness"}]}`, "prompt"},
		{"tool", livecfg.Prompt, `{"tools":[{"type":"function","function":{"name":"read","description":"DeepSeek Harness"}}]}`, "prompt"},
		{"summary", livecfg.Thinking, `{"model":"m","reasoningEffort":"high"}`, "thinking"},
		{"switch", livecfg.Thinking, `{"model":"deepseek-v4.1-flash","thinking":{},"reasoning_effort":"high","reasoning_summary":"auto"}`, "thinking"},
		{"adjust", livecfg.Thinking, `{"model":"m","reasoningEffort":"medium","reasoning_summary":"auto"}`, "thinking"},
		{"catalog", livecfg.Budget, `{"model":"deepseek-v4.1-flash"}`, "budget"},
		{"clamp", livecfg.Budget, `{"model":"gpt-6","max_tokens":1}`, "budget"},
		{"rejected", all, `{"model":"deepseek-v4.1-flash","max_tokens":99999}`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &ChatBehavior{Policy: tc.policy}
			prepare := func() ([]byte, string, string, error) {
				return prepareChatBody([]byte(tc.body), true, true, map[string][]string{"deepseek-v4.1-flash": {"high"}, "m": {"high"}}, nil, map[string]int64{"deepseek-v4.1-flash": 12000}, "cn", nil, "", "cid", false, 1, "turn", "trace", "", b)
			}
			plain, req, eff, err := prepare()
			if (err != nil) != (tc.name == "rejected") {
				t.Fatalf("unexpected result: %s %v", plain, err)
			}
			var got []string
			b.NoteChange = func(reason string) { got = append(got, reason) }
			before := PrepareBodyParseCount()
			out, r, e, observedErr := prepare()
			if PrepareBodyParseCount() != before+1 || !bytes.Equal(out, plain) || req != r || eff != e || err != observedErr {
				t.Fatalf("observation changed preparation: %s vs %s", plain, out)
			}
			if strings.Join(got, " ") != tc.want {
				t.Fatalf("got %v, want %q; output %s", got, tc.want, out)
			}
		})
	}
}
