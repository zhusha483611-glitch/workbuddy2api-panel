package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
)

func TestBehaviorMigration(t *testing.T) {
	for _, raw := range []string{`{"behavior":{"mode":"guess"}}`, `{"behavior":{"allow":["SECRET"]}}`, `{"behavior":null}`, `{"prompt":{"mode":"append"}}`, `{"prompt":{"mode":"custom"},"behavior":{"mode":"enhanced"}}`} {
		if _, err := ParseConfig([]byte(raw)); err == nil || strings.Contains(err.Error(), "SECRET") {
			t.Errorf("expected safe rejection: %v", err)
		}
	}
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(`{"features":{"toolonly_enabled":true}}`), 0600); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		c, err := Load(path)
		if err != nil || c.legacyBehavior != (i == 0) || c.Behavior.Mode != "native" || c.Policy != 0 || !c.Features.ToolOnlyEnabled {
			t.Fatalf("load %d: %v", i, err)
		}
		added, err := FillMissingConfigKeys(path)
		if err != nil || (len(added) > 0) != (i == 0) {
			t.Fatalf("fill %d: %v %v", i, added, err)
		}
	}
	if err := os.WriteFile(path, []byte(`{"behavior":{"mode":"enhanced","allow":["narration","toolonly","hosted_search","length"]}}`), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if c.Policy != livecfg.Narration|livecfg.ToolOnly|livecfg.HostedSearch|livecfg.Length || c.Policy.Effective(livecfg.Snapshot{NarrationOff: true, ToolOnlyOff: true, WebSearchOff: true}) != livecfg.Length {
		t.Fatal(c.Policy)
	}
	t.Setenv("WB2A_BEHAVIOR_MODE", "native")
	if c, err := Load(path); err != nil || c.Policy != 0 {
		t.Fatalf("env override: %v", err)
	}
}
