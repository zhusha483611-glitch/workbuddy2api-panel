package upstream

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestFidelityToolTerminal(t *testing.T) {
	for _, reason := range []string{"length", "content_filter"} {
		raw := `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"a","function":{"name":"read","arguments":"{}"}}]},"finish_reason":"` + reason + `"}]}` + "\n\ndata: [DONE]\n\n"
		resp, err := Aggregate(strings.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		c := resp["choices"].([]any)[0].(map[string]any)
		if c["finish_reason"] != reason || c["message"].(map[string]any)["tool_calls"] != nil {
			t.Errorf("unsafe %s: %v", reason, c)
		}
	}
}

func TestFidelityAggregateToSSE(t *testing.T) {
	const call = `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"type":"function","id":"a","function":{"name":"read_file","arguments":"{}"}}]}}]}` + "\n\n"
	const finish = `data: {"choices":[{"delta":{},"finish_reason":"tool_calls"}]}` + "\n\n"
	const done = "data: [DONE]\n\n"
	resp, err := Aggregate(strings.NewReader(call + finish + done))
	if err != nil || EmptyCompletion(resp) {
		t.Fatal(err, resp)
	}
	w := httptest.NewRecorder()
	if err := SynthesizeStream(w, resp); err != nil || !strings.Contains(w.Body.String(), `"name":"read_file"`) || strings.Count(w.Body.String(), `"finish_reason":"tool_calls"`) != 1 {
		t.Fatal(err, w.Body)
	}
	for _, raw := range []string{strings.Replace(call, `"{}"`, `"{"`, 1) + finish + done, call + `data: {"error":{"message":"late"}}` + "\n\n" + done, call, call + done} {
		stream := httptest.NewRecorder()
		if err := StreamHint(stream, strings.NewReader(raw), nil, WithToolValidation()); err != nil || !strings.Contains(stream.Body.String(), `"error"`) || strings.Contains(stream.Body.String(), `"finish_reason":"tool_calls"`) {
			t.Errorf("bad stream: %v %s", err, stream.Body)
		}
		resp, err := Aggregate(strings.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		c := resp["choices"].([]any)[0].(map[string]any)
		if c["finish_reason"] != "length" || c["message"].(map[string]any)["tool_calls"] != nil {
			t.Errorf("unsafe completion: %v", c)
		}
	}
}
