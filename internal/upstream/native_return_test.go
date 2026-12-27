package upstream

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

func checkNativeReturn(t *testing.T, choice, want string, frames ...string) {
	t.Helper()
	raw := ""
	for _, frame := range frames {
		raw += `data: {"choices":[` + frame + "]}\n\n"
	}
	raw += "data: [DONE]\n\n"
	check := func(path, out string, rejected bool) {
		t.Helper()
		finish := `"finish_reason":"` + want + `"`
		if want == "length" && path == "stream" {
			finish = `"error"`
		}
		if rejected != (want == "length") || !strings.Contains(out, "visible") || strings.Contains(out, `"function_call"`) || strings.Count(out, finish) != 1 ||
			(want != "tool_calls" && (strings.Contains(out, `"tool_calls"`) || strings.Contains(out, `"arguments"`))) ||
			(want == "tool_calls" && (strings.Count(out, `"name":"A"`) != 1 || strings.Count(out, `"arguments":"{}"`) != 1)) {
			t.Errorf("%s rejected=%v: %s", path, rejected, out)
		}
	}
	v := NewToolValidation(nil, choice, false, false)
	w := httptest.NewRecorder()
	if err := StreamHint(w, strings.NewReader(raw), nil, v.StreamOption()); err != nil {
		t.Fatal(err)
	}
	check("stream", w.Body.String(), v.Rejected)
	v = NewToolValidation(nil, choice, false, false)
	resp, err := v.Aggregate(strings.NewReader(raw), nil)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(resp)
	if err != nil {
		t.Fatal(err)
	}
	check("sync", string(body), v.Rejected)
	w = httptest.NewRecorder()
	if err := SynthesizeStream(w, resp); err != nil {
		t.Fatal(err)
	}
	check("pseudo", w.Body.String(), v.Rejected)
}

func TestNativeReturnLegacy(t *testing.T) {
	const call = `{"delta":{"content":"visible","function_call":{"name":"A","arguments":"{}"}}}`
	const stop = `{"delta":{},"finish_reason":"stop"}`
	checkNativeReturn(t, "none", "length", call, stop)
	checkNativeReturn(t, "auto", "length", call, `{"delta":{},"finish_reason":"function_call"}`)
	checkNativeReturn(t, "none", "stop", `{"delta":{"content":"visible","function_call":{"name":"","arguments":""}}}`, stop)
}

func TestNativeReturnChoice(t *testing.T) {
	const call = `{"delta":{"content":"visible","tool_calls":[{"id":"a","function":{"name":"A","arguments":"{}"}}]}}`
	const finish = `{"index":0,"delta":{},"finish_reason":"tool_calls"}`
	checkNativeReturn(t, "auto", "tool_calls", call, finish)
	checkNativeReturn(t, "auto", "length", `{"index":1,`+call[1:], finish)
	checkNativeReturn(t, "auto", "length", call, strings.Replace(finish, ":0", ":1", 1))
	checkNativeReturn(t, "auto", "length", call+`,{"delta":{}}`, finish)
	checkNativeReturn(t, "auto", "length", call, finish, finish)
	checkNativeReturn(t, "auto", "stop", `{"index":1,"delta":{"content":"visible"},"finish_reason":"stop"}`)
}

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
