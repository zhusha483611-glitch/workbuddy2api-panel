package upstream

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestRedactToolIDPrecision(t *testing.T) {
	defer resetRedact()
	SetRedact(true, []string{"masked-fixture"}, nil)
	const raw = `{"id":9007199254740993,"name":"masked-fixture"}`
	masked := maskJSONArgs(raw, redactCfg.Load())
	if strings.Contains(masked, "masked-fixture") || !strings.Contains(masked, "9007199254740993") || restoreJSONArgs(masked) != raw {
		t.Error("redaction changed the integer ID or missed the sensitive value")
	}
}

func TestFidelityProbeKeepsMask(t *testing.T) {
	defer resetRedact()
	const value = "masked-fixture"
	SetRedact(true, []string{value}, nil)
	tok := redactPlaceholder("WORD", value)
	raw := `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c","type":"function","function":{"name":"web_search","arguments":"{\"query\":\"` + tok + `\"}"}}]},"finish_reason":"tool_calls"}]}` + "\n\ndata: [DONE]\n\n"
	for _, probe := range []bool{true, false} {
		aggregate := Aggregate
		if probe {
			aggregate = AggregateHostedProbe
		}
		result, err := aggregate(strings.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(result)
		if strings.Contains(string(b), value) == probe || strings.Contains(string(b), tok) != probe {
			t.Errorf("probe=%t: incorrect masking", probe)
		}
	}
}
