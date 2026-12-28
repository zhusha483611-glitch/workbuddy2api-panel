package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
	"github.com/misakano7545/workbuddy2api-panel/internal/pool"
	"github.com/misakano7545/workbuddy2api-panel/internal/scheduler"
	"github.com/misakano7545/workbuddy2api-panel/internal/upstream"
)

func TestF1BehaviorSavePreservesFile(t *testing.T) {
	t.Setenv("WB2A_BEHAVIOR_MODE", "native")
	t.Setenv("WB2A_AUTH_DIR", t.TempDir())
	path := filepath.Join(t.TempDir(), "config.json")
	const seed = `{"behavior":{"mode":"enhanced","allow":["length"],"owner":9007199254740993},"features":{"toolonly_enabled":false}}`
	if err := os.WriteFile(path, []byte(seed), 0600); err != nil {
		t.Fatal(err)
	}
	running, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	p := pool.New("")
	defer p.Close()
	up := upstream.New()
	sch := scheduler.New(scheduler.Config{Pool: p, Upstream: up})
	fields, err := saveConfig([]byte(`{"prompt":{"keep_recent_rounds":2}}`), path, livecfg.New(livecfg.Snapshot{}), p, up, sch, nil, nil, running)
	if err != nil || len(fields) != 0 || running.Policy != 0 {
		t.Fatalf("managed save: %v %v", fields, err)
	}
	raw, err := os.ReadFile(path)
	if err != nil || !strings.Contains(string(raw), "9007199254740993") {
		t.Fatalf("lost unknown field: %v", err)
	}
	disk, err := ParseConfig(raw)
	if err != nil || disk.Policy != livecfg.Length || disk.Features.ToolOnlyEnabled || disk.Prompt.KeepRecentRounds != 2 {
		t.Fatalf("changed disk settings: %v", err)
	}
}
