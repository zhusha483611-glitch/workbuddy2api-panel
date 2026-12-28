package usage

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestG5PartialCreditRollup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage.json")
	old := `{"version":4,"buckets":[
		{"s":"h:2025-01-02T10","r":"cn","u":"u","m":"m","q":1,"t":100,"cn":1,"ct":100,"cr":1},
		{"s":"h:2025-01-02T11","r":"cn","u":"u","m":"m","q":1,"cn":1,"cr":3}
	]}`
	if err := os.WriteFile(path, []byte(old), 0600); err != nil {
		t.Fatal(err)
	}
	r := New(path)
	r.Add(time.Date(2025, 1, 2, 11, 0, 0, 0, time.Local), "cn", "u", "m", Delta{HasCredit: true, Credit: 2, HasPromptTokens: true, PromptTokens: 7}, true)
	r.Rollup(time.Date(2026, 1, 1, 0, 0, 0, 0, time.Local))
	r.Save()
	restored := New(path)
	if len(restored.buckets) != 1 || restored.buckets["d:2025-01-02|cn|u|m|"] == nil {
		t.Fatalf("expected one daily bucket: %+v", restored.buckets)
	}
	s := restored.Snapshot(0, nil)
	if s.Totals.TotalTokens != 100 || s.Totals.Credits != 6 || s.Totals.CreditSamples != 3 || s.Totals.CreditsPer1MTokens != 10000 ||
		len(s.CreditByAccount) != 1 || s.CreditByAccount[0].CreditsPer1MTokens != 10000 {
		t.Fatalf("restored totals=%+v accounts=%+v", s.Totals, s.CreditByAccount)
	}
}
