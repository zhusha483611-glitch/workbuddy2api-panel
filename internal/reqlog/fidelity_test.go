package reqlog

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestFidelityEvent(t *testing.T) {
	var old Event
	if err := json.Unmarshal([]byte(`{"attempts":1}`), &old); err != nil || old.Fidelity != nil {
		t.Fatal(err)
	}
	zero := int64(0)
	old.Fidelity = &Fidelity{UpstreamCalls: 2, SemanticRetries: 1, OriginalFinish: "length", ReturnedFinish: "stop", VisibleTokens: &zero, MissingUsage: 2, Changes: []string{"length"}}
	raw, err := json.Marshal(old)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"billed_tokens", "context", "arguments", "messages", "authorization"} {
		if strings.Contains(string(raw), `"`+key+`"`) {
			t.Fatalf("unexpected %s in %s", key, raw)
		}
	}
	var next Event
	if err := json.Unmarshal(raw, &next); err != nil || next.Attempts != 1 || next.Fidelity == nil || next.Fidelity.UpstreamCalls != 2 || next.Fidelity.VisibleTokens == nil || *next.Fidelity.VisibleTokens != 0 || next.Fidelity.BilledTokens != nil {
		t.Fatalf("round trip: %s %v", raw, err)
	}
}
