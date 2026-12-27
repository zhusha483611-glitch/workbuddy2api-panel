package upstream

import (
	"strings"
	"testing"
)

func TestNativeReturnFlush(t *testing.T) {
	const first = `data: {"choices":[{"delta":{"content":"f0","reasoning_content":"thought","tool_calls":[{"index":0,"id":"a","function":{"name":"read","arguments":"{}"}}]}}]}` + "\n\n"
	for _, finish := range []string{"stop", "tool_calls", "length", "content_filter"} {
		t.Run(finish, func(t *testing.T) {
			last := `data: {"choices":[{"delta":{"content":"f1"},"finish_reason":"` + finish + `"}]}` + "\n\n"
			raw := first + last + "data: [DONE]\n\n"
			w := &flushProbe{}
			r := &laggedReader{t: t, w: w, frames: []string{first, last, "data: [DONE]\n\n"}}
			if err := StreamHint(w, r, nil, WithToolValidation()); err != nil {
				t.Fatal(err)
			}
			want := finish == "stop" || finish == "tool_calls"
			if len(r.lagged) != 0 || !strings.Contains(w.flushed, `"reasoning_content":"thought"`) || strings.Count(w.flushed, `"finish_reason":"`+finish+`"`) != 1 || strings.Contains(w.flushed, `"tool_calls":[`) != want {
				t.Fatal(r.lagged, w.flushed)
			}
			resp, err := NewToolValidation(nil, nil, false, false).Aggregate(strings.NewReader(raw), nil)
			if err != nil {
				t.Fatal(err)
			}
			c := resp["choices"].([]any)[0].(map[string]any)
			if c["finish_reason"] != finish || (c["message"].(map[string]any)["tool_calls"] != nil) != want {
				t.Fatal(c)
			}
		})
	}
}
