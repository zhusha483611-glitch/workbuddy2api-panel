package upstream

import (
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
)

func TestFidelityHistoryGate(t *testing.T) {
	const body = `{"model":"glm-5.2","prompt_cache_key":"fixed","messages":[
		{"role":"system","content":"one"},{"role":"user","content":"old"},{"role":"assistant","content":"reply"},{"role":"developer","content":"two"},
		{"role":"user","content":"new"},{"role":"assistant","content":"reply","reasoning_content":"trace"},{"role":"user","content":"internal","startsNewUserRequest":false}]}`
	c := &Client{}
	for _, tc := range []struct {
		grant  livecfg.Policy
		keep   int
		want   string
		mirror bool
	}{
		{0, 1, "system,user,assistant,developer,user,assistant,user", false},
		{livecfg.Thinking, 1, "system,user,assistant,developer,user,assistant,user", false},
		{livecfg.History, 0, "system,user,assistant,developer,user,assistant,user", true},
		{livecfg.History, 1, "system,developer,user,assistant,user", true},
	} {
		c.KeepRecentRounds.Store(int64(tc.keep))
		out, _, _, err := c.prepareBody([]byte(body), "cn", "u", "cid", "turn", "", &ChatBehavior{Policy: tc.grant})
		if err != nil {
			t.Fatal(err)
		}
		obj := budgetObj(t, string(out))
		msgs := obj["messages"].([]any)
		if rolesOf(obj) != tc.want || obj["prompt_cache_key"] != "fixed" || obj["extra_vars"].(map[string]any)["initiator"] != "agent" {
			t.Fatal(obj)
		}
		assistant := msgs[len(msgs)-2].(map[string]any)
		if (assistant["reasoning"] == "trace") != tc.mirror || assistant["reasoning_content"] != "trace" || msgs[len(msgs)-3].(map[string]any)["conversationRequestId"] != "turn" {
			t.Fatal(msgs)
		}
	}
}

func TestFidelityNoReasoningPlaceholder(t *testing.T) {
	const body = `{"model":"deepseek-v4.1-flash","thinking":{"type":"enabled"},"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"ok"}]}`
	for _, grant := range []livecfg.Policy{0, livecfg.Thinking | livecfg.History} {
		c := &Client{}
		out, _, _, err := c.prepareBody([]byte(body), "cn", "u", "cid", "turn", "", &ChatBehavior{Policy: grant})
		if err != nil {
			t.Fatal(err)
		}
		assistant := budgetObj(t, string(out))["messages"].([]any)[1].(map[string]any)
		if assistant["reasoning"] != nil || assistant["reasoning_content"] != nil {
			t.Fatal(assistant)
		}
	}
}
