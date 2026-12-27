package upstream

import (
	"encoding/json"
	"testing"
)

func TestModelCapabilitiesExact(t *testing.T) {
	var entry dynModelEntry
	if err := json.Unmarshal([]byte(`{"id":"m-v2","supportsToolCall":false,"supportsImages":false,"maxInputTokens":12000,"maxOutputTokens":512}`), &entry); err != nil {
		t.Fatal(err)
	}
	cn := entry.modelInfo()
	global, ok := parseGlobalModelLoose(map[string]any{"id": "m-v2", "supportsToolCall": true, "supportsReasoning": false})
	if !ok || !global.SupportsToolCallSet || !global.SupportsReasoningSet || global.SupportsReasoning {
		t.Fatal(global)
	}
	if cn.SupportsReasoningSet || !cn.SupportsImagesSet || cn.SupportsImages || !cn.SupportsToolCallSet {
		t.Fatal(cn)
	}
	merged := enrichModelInfos([]ModelInfo{cn}, []ModelInfo{global})[0]
	if merged.SupportsToolCall || !merged.SupportsReasoningSet {
		t.Fatal(merged)
	}
	c := new(Client)
	c.storeModelMaxOut("cn", []ModelInfo{cn})
	c.storeModelMaxOut("global", []ModelInfo{global})
	if m, ok := c.ModelCapabilities("", "m-v2"); !ok || m.SupportsToolCall || m.MaxTokens != 512 || m.ContextWindow != 12000 {
		t.Fatal(m)
	}
	if m, ok := c.ModelCapabilities("global", "m-v2"); !ok || !m.SupportsToolCall || m.SupportsImagesSet || m.MaxTokens != 0 || m.ContextWindow != 0 {
		t.Fatal(m)
	}
	if _, ok := c.ModelCapabilities("global", "m-v1"); ok {
		t.Fatal("invented a version")
	}
	c.storeModelMaxOut("cn", nil)
	if _, ok := c.ModelCapabilities("cn", "m-v2"); ok {
		t.Fatal("stale capabilities")
	}
}
