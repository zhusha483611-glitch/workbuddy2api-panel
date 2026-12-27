package upstream

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
)

func TestFidelityRetryBudgetAlias(t *testing.T) {
	obj := budgetObj(t, `{"max_completion_tokens":40}`)
	if !EnsureMinBudget(obj, 8192) || obj["max_completion_tokens"] != nil || budgetOf(obj) != 8192 {
		t.Fatal(obj)
	}
}

func TestFidelityParameters(t *testing.T) {
	c := &Client{}
	c.StoreModelMaxOutForTest("cn", map[string]int64{"deepseek-v4.1-flash": 12000})
	c.SetEffortPolicy(&EffortPolicy{Enabled: true, DefaultEffort: "high", OverrideScope: OverrideScopeAll})
	for _, tc := range []struct {
		name     string
		grant    livecfg.Policy
		in, want string
	}{
		{"defaults", 0, `{}`, `{}`},
		{"off", 0, `{"reasoning_effort":"off"}`, `{"reasoning_effort":"off"}`},
		{"disabled", livecfg.Budget, `{"thinking":{"type":"disabled"},"max_tokens":27}`, `{"thinking":{"type":"disabled"},"max_tokens":27}`},
		{"level", 0, `{"reasoning_effort":"low","max_completion_tokens":200}`, `{"reasoning_effort":"low","max_tokens":200}`},
		{"options", 0, `{"reasoning_summary":"detailed","max_output_tokens":256,"temperature":0,"top_p":0.73,"stop":"\n end "}`, `{"reasoning_summary":"detailed","max_tokens":256,"temperature":0,"top_p":0.73,"stop":["\n end "]}`},
		{"thinking only", livecfg.Thinking, `{"max_tokens":40}`, `{"thinking":{"type":"enabled"},"reasoning_effort":"high","reasoning_summary":"auto","max_tokens":40}`},
		{"budget only", livecfg.Budget, `{"reasoning_effort":"high","max_tokens":40}`, `{"reasoning_effort":"high","max_tokens":8192}`},
		{"unknown", 0, `{"model":"other","reasoningEffort":"new"}`, `{"reasoningEffort":"new"}`},
		{"too large", 0, `{"max_tokens":12001}`, ""},
		{"too small", 0, `{"model":"gpt-6-sol","max_completion_tokens":1}`, ""},
		{"conflict", 0, `{"max_tokens":32,"max_completion_tokens":64}`, ""},
		{"invalid", 0, `{"max_completion_tokens":1.2}`, ""},
		{"unsupported", 0, `{"reasoning_effort":"medium"}`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := budgetObj(t, tc.in)
			if in["model"] == nil {
				in["model"] = "deepseek-v4.1-flash"
			}
			body, _ := json.Marshal(in)
			out, _, _, err := c.prepareBody(body, "cn", "uid", "", "", "", &ChatBehavior{Policy: tc.grant})
			if tc.want == "" {
				if !errors.Is(err, ErrLossyConversion) {
					t.Fatalf("want rejection, got %s, %v", out, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			got, want := budgetObj(t, string(out)), budgetObj(t, tc.want)
			for _, key := range []string{"thinking", "reasoning_effort", "reasoningEffort", "reasoning_summary", "max_tokens", "max_output_tokens", "max_completion_tokens", "temperature", "top_p", "stop"} {
				if !reflect.DeepEqual(got[key], want[key]) {
					t.Errorf("%s: got %v want %v", key, got[key], want[key])
				}
			}
		})
	}
}
