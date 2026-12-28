package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestG6StartupRules(t *testing.T) {
	t.Setenv("WB2A_NO_AUTH_MIGRATION", "1")
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	write := func(name string, raw []byte) {
		t.Helper()
		if err := os.WriteFile(name, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := Load(path); !configFileMissing(path, err) {
		t.Fatalf("first install: %v", err)
	}
	write(path, []byte("null"))
	if _, err := Load(path); err == nil {
		t.Error("null configuration accepted as defaults")
	}
	if _, err := FillMissingConfigKeys(path); err == nil {
		t.Error("null configuration accepted for auto-fill")
	}
	for _, mode := range []string{"append", "custom"} {
		t.Run(mode, func(t *testing.T) {
			file := filepath.Join(dir, mode+".md")
			raw, err := json.Marshal(map[string]any{
				"behavior": map[string]any{"mode": "enhanced", "allow": []string{"prompt"}},
				"prompt":   map[string]string{"mode": mode, "file": file},
			})
			if err != nil {
				t.Fatal(err)
			}
			write(path, raw)
			if _, err := Load(path); err == nil || configFileMissing(path, err) {
				t.Errorf("missing prompt must not trigger first-install defaults: %v", err)
			}
			for _, content := range []string{"", " \r\n"} {
				write(file, []byte(content))
				if _, err := Load(path); err == nil {
					t.Errorf("blank %s rules silently disabled", mode)
				}
			}
		})
	}
}
