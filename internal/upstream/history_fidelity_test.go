package upstream

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestFidelityHistory(t *testing.T) {
	const a = `{"id":"a","type":"function","function":{"name":"read","arguments":"{}"}}`
	const b = `{"id":"b","type":"function","function":{"name":"read","arguments":"{}"}}`
	const ra = `{"role":"tool","tool_call_id":"a","content":"first"}`
	const rb = `{"role":"tool","tool_call_id":"b","content":"second"}`
	const user = `{"role":"user","content":"next"}`
	calls := func(args ...string) string {
		return `{"role":"assistant","tool_calls":[` + strings.Join(args, ",") + `]}`
	}
	for _, tc := range []struct {
		name  string
		valid bool
		msgs  []string
	}{
		{"parallel", true, []string{user, calls(a, b), rb, ra, user}},
		{"rounds", true, []string{calls(a), ra, user, calls(b), rb}},
		{"text", true, []string{`{"role":"user","content":"[{\"type\":\"text\",\"text\":\"\"}]"}`, `{"role":"assistant","reasoning_content":"trace","content":"ok"}`}},
		{"orphan", false, []string{ra}},
		{"missing result", false, []string{calls(a, b), ra}},
		{"duplicate result", false, []string{calls(a), ra, ra}},
		{"duplicate id", false, []string{calls(a), ra, calls(a), ra}},
		{"wrong id", false, []string{calls(a), rb}},
		{"interrupted", false, []string{calls(a), user, ra}},
		{"missing result content", false, []string{calls(a), `{"role":"tool","tool_call_id":"a"}`}},
		{"missing name", false, []string{calls(strings.Replace(a, "read", " ", 1)), ra}},
		{"missing arguments", false, []string{calls(strings.Replace(a, `,"arguments":"{}"`, "", 1)), ra}},
		{"bad arguments", false, []string{calls(strings.Replace(a, `{}`, `{`, 1)), ra}},
		{"empty part", false, []string{`{"role":"user","content":[{"type":"text","text":""}]}`}},
		{"lossy part", false, []string{`{"role":"assistant","content":[{"type":"reasoning_text","text":"trace"}]}`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var msgs []any
			if err := json.Unmarshal([]byte("["+strings.Join(tc.msgs, ",")+"]"), &msgs); err != nil {
				t.Fatal(err)
			}
			before, _ := json.Marshal(msgs)
			if validChatHistory(msgs) != tc.valid {
				t.Errorf("expected valid=%t", tc.valid)
			}
			after, _ := json.Marshal(msgs)
			if string(after) != string(before) {
				t.Errorf("history changed: %s", after)
			}
		})
	}
}
