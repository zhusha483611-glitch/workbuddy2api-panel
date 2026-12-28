package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
	"github.com/misakano7545/workbuddy2api-panel/internal/pool"
	"github.com/misakano7545/workbuddy2api-panel/internal/scheduler"
	"github.com/misakano7545/workbuddy2api-panel/internal/upstream"
)

func TestF5UpgradeRollback(t *testing.T) {
	t.Setenv("WB2A_NO_AUTH_MIGRATION", "1")
	for _, key := range []string{"WB2A_BEHAVIOR_MODE", "WB2A_PROMPT_MODE", "WB2A_PROMPT_FILE"} {
		t.Setenv(key, "")
	}
	dir := t.TempDir()
	t.Setenv("WB2A_AUTH_DIR", filepath.Join(dir, "auths"))
	path := filepath.Join(dir, "config.json")
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(name, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	read := func(name string) string {
		t.Helper()
		b, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	load := func() *Config {
		t.Helper()
		c, err := Load(path)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	p := pool.New("")
	defer p.Close()
	up := upstream.New()
	sch := scheduler.New(scheduler.Config{Pool: p, Upstream: up})
	live := livecfg.New(livecfg.Snapshot{})
	if _, err := WriteDefault(path); err != nil {
		t.Fatal(err)
	}
	if c := load(); c.legacyBehavior || c.Behavior.Mode != "native" || len(c.Behavior.Allow) != 0 || c.Policy != 0 || c.Prompt.Mode != "passthrough" {
		t.Fatal("new install is not native passthrough")
	}
	const old = `{"features":{"toolonly_enabled":true,"narration_enabled":false},"prompt":{"keep_recent_rounds":7},"local":{"owner":"ops"}}`
	backup := filepath.Join(dir, "before-upgrade.json")
	write(path, old)
	write(backup, read(path))
	for i := 1; i <= 2; i++ {
		running := load()
		if !running.legacyBehavior || running.Policy != 0 || running.Behavior.Mode != "native" {
			t.Fatal("legacy switches granted behavior")
		}
		if added, err := FillMissingConfigKeys(path); err != nil || !slices.Contains(added, "behavior") || read(path+".bak") != old {
			t.Fatalf("upgrade %d: %v %v", i, added, err)
		}
		if added, err := FillMissingConfigKeys(path); err != nil || len(added) != 0 {
			t.Fatalf("non-idempotent: %v %v", added, err)
		}
		save := func(body string) []string {
			t.Helper()
			fields, err := saveConfig([]byte(body), path, live, p, up, sch, nil, nil, running)
			if err != nil {
				t.Fatal(err)
			}
			return fields
		}
		for _, patch := range []string{`{"behavior":{"mode":"enhanced","allow":["narration","length"]}}`, `{"features":{"toolonly_enabled":false}}`} {
			fields := save(patch)
			if !slices.Contains(fields, "behavior.mode") || !slices.Contains(fields, "behavior.allow") || running.Policy != 0 {
				t.Fatalf("pending: %v", fields)
			}
		}
		running = load()
		if running.legacyBehavior || running.Policy.Effective(live.Load()) != livecfg.Length || running.Prompt.KeepRecentRounds != 7 || running.Features.ToolOnlyEnabled || !strings.Contains(read(path), `"owner": "ops"`) {
			t.Fatal("restart lost policy, switches or custom field")
		}
		if fields := save(`{}`); slices.Contains(fields, "behavior.mode") || slices.Contains(fields, "behavior.allow") {
			t.Fatal(fields)
		}
		write(path, `{"behavior":`)
		if c := load(); c.Policy != running.Policy || c.Features.ToolOnlyEnabled {
			t.Fatal("damaged primary did not recover last saved policy")
		}
		write(path+".bak", `{`)
		if _, err := Load(path); err == nil {
			t.Fatal("both copies damaged: must not start with defaults")
		}
		write(path, read(backup))
		if read(path) != old || load().Policy != 0 {
			t.Fatalf("rollback %d failed", i)
		}
	}
}

func TestF5MandatoryPrompt(t *testing.T) {
	t.Setenv("WB2A_NO_AUTH_MIGRATION", "1")
	t.Setenv("WB2A_BEHAVIOR_MODE", "")
	t.Setenv("WB2A_PROMPT_MODE", "")
	t.Setenv("WB2A_PROMPT_FILE", "")
	dir := t.TempDir()
	t.Setenv("WB2A_AUTH_DIR", filepath.Join(dir, "auths"))
	path, rules := filepath.Join(dir, "config.json"), filepath.Join(dir, "rules.md")
	if err := os.WriteFile(rules, []byte("required-rule"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"custom", "append"} {
		t.Run(mode, func(t *testing.T) {
			cfg := map[string]any{"prompt": map[string]string{"mode": mode, "file": rules}}
			write := func() []byte {
				raw, err := json.Marshal(cfg)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, raw, 0600); err != nil {
					t.Fatal(err)
				}
				return raw
			}
			old := write()
			if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "behavior") {
				t.Fatalf("conflict: %v", err)
			}
			if got, err := os.ReadFile(path); err != nil || !bytes.Equal(old, got) {
				t.Fatal("failed startup rewrote rules")
			}
			cfg["behavior"] = livecfg.Behavior{Mode: "enhanced", Allow: []string{"prompt"}}
			valid := write()
			c, err := Load(path)
			if err != nil || c.Prompt.Mode != mode || !c.Policy.Allows(livecfg.Prompt) || !strings.Contains(c.PromptText, "required-rule") {
				t.Fatalf("explicit migration: %v", err)
			}
			if _, err := saveConfig([]byte(`{"behavior":{"allow":[]}}`), path, nil, nil, nil, nil, nil, nil, c); err == nil || !strings.Contains(err.Error(), "behavior") {
				t.Fatalf("removed mandatory rule: %v", err)
			}
			if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, valid) {
				t.Fatal("failed save rewrote rules")
			}
			t.Setenv("WB2A_BEHAVIOR_MODE", "native")
			if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "behavior") {
				t.Fatalf("environment disabled rule: %v", err)
			}
		})
	}
}
