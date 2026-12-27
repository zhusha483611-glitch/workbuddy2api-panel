package upstream

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
)

func TestFidelityNativeTools(t *testing.T) {
	c := &Client{}
	const decl = `"tools":[{"type":"function","function":{"name":"f","strict":true,"parameters":{"type":"object","additionalProperties":false,"properties":{"n":{"const":9007199254740993},"x":{"type":["string","null"],"pattern":"\\u0000"}},"required":["n","x"]}}}]`
	for choice, want := range map[string]string{
		`"auto"`: "auto", `{"type":"auto"}`: "auto",
		`"required"`: "required", `{"type":"required"}`: "required",
		`"none"`: "", `{"type":"none"}`: "",
		`"f"`: "f", `{"type":"function","name":"f"}`: "f",
		`{"type":"function","function":{"name":"f"}}`: "f",
	} {
		body := []byte(`{"model":"m","max_completion_tokens":123,"parallel_tool_calls":false,"tool_choice":` + choice + `,` + decl + `}`)
		out, _, _, err := c.prepareBody(body, "cn", "", "", "", "", &ChatBehavior{})
		if err != nil {
			t.Fatal(choice, err)
		}
		var got map[string]json.RawMessage
		if err := json.Unmarshal(out, &got); err != nil {
			t.Fatal(err)
		}
		if string(got["parallel_tool_calls"]) != "false" || string(got["max_tokens"]) != "123" || got["messages"] != nil {
			t.Fatal(string(out))
		}
		if want == "" {
			if got["tools"] != nil || got["tool_choice"] != nil {
				t.Fatal(string(out))
			}
			continue
		}
		if string(got["tool_choice"]) != `"`+want+`"` {
			t.Fatal(string(out))
		}
		assertToolJSON(t, got["tools"], decl[len(`"tools":`):])
	}
}

func assertToolJSON(t *testing.T, got []byte, want string) {
	t.Helper()
	canonical := func(raw string) string {
		var v any
		d := json.NewDecoder(strings.NewReader(raw))
		d.UseNumber()
		if err := d.Decode(&v); err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(v)
		return string(b)
	}
	if canonical(string(got)) != canonical(want) {
		t.Fatalf("got %s want %s", got, want)
	}
}

func TestFidelityNativeToolGate(t *testing.T) {
	c := &Client{}
	const f = `{"type":"function","function":{"name":"f"}}`
	const tools = `"tools":[` + f + `],`
	for _, fields := range []string{
		tools + `"tool_choice":{"type":"function"}`,
		tools + `"tool_choice":{"type":"allowed_tools"}`,
		tools + `"tool_choice":{"type":"auto","allowed_tools":[]}`,
		tools + `"tool_choice":"g"`, `"tool_choice":"required"`,
		tools + `"parallel_tool_calls":"false"`,
		`"tools":[` + f + `,` + f + `]`,
		`"tools":[{"type":"function","function":{"name":"f","parameters":[]}}]`,
		`"tools":[{"type":"function","function":{"name":"f","parameters":{"$ref":"#/$defs/Missing"}}}]`,
		`"tools":[{"type":"function","function":{"name":"f","parameters":{"$defs":{"A":{"$ref":"#/$defs/A"}},"properties":{"x":{"$ref":"#/$defs/A"}}}}}]`,
		`"tools":[{"type":"function","name":"auto"}],"tool_choice":{"type":"function","name":"auto"}`,
		`"tools":[{"type":"function","name":"f","strict":"false"}]`,
		`"tools":[{"type":"function","name":"f","parameters":{"$defs":{"A":{"properties":{"x":{}}}},"$ref":"#/$defs/A","additionalProperties":false}}]`,
	} {
		body := []byte(`{"model":"kimi-k2",` + fields + `}`)
		_, _, _, err := c.prepareBody(body, "cn", "", "", "", "", &ChatBehavior{})
		if !errors.Is(err, ErrLossyConversion) || !errors.Is(c.CheckHostedInput(body, "cn", "kimi-k2", 0), ErrLossyConversion) {
			t.Errorf("accepted %s", fields)
		}
	}
}

func TestFidelityNativeToolExpansionLimit(t *testing.T) {
	c := &Client{}
	const ref = `{"$ref":"#/$defs/leaf"}`
	const start = `{"model":"kimi-k2","tools":[{"type":"function","name":"f","parameters":{"$defs":{"leaf":{"type":"string"}},"allOf":[`
	body := []byte(start + strings.Repeat(ref+",", 3500) + ref + `]}}]}`)
	b := &ChatBehavior{Policy: livecfg.Prompt | livecfg.Budget}
	_, _, _, err := c.prepareBody(body, "cn", "", "", "", "", b)
	if !errors.Is(err, ErrLossyConversion) || !errors.Is(c.CheckHostedInput(body, "cn", "kimi-k2", b.Policy), ErrLossyConversion) {
		t.Fatal("expanded beyond the limit")
	}
	body = []byte(strings.Replace(string(body), `"tools":`, `"tool_choice":"none","tools":`, 1))
	out, _, _, err := c.prepareBody(body, "cn", "", "", "", "", b)
	if err != nil || strings.Contains(string(out), `"tools"`) {
		t.Fatalf("none must suppress before expansion: %v", err)
	}
}

func TestFidelityNativeToolRecursive(t *testing.T) {
	const defs = `"$defs":{"node":{"type":"object","properties":{"next":{"$ref":"#/$defs/node"}}}}`
	const body = `{"model":"m","tools":[{"type":"function","function":{"name":"f","parameters":{` + defs + `,"$ref":"#/$defs/node"}}}]}`
	c := &Client{}
	out, _, _, err := c.prepareBody([]byte(body), "cn", "", "", "", "", &ChatBehavior{})
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]json.RawMessage
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatal(err)
	}
	assertToolJSON(t, got["tools"], `[{"type":"function","function":{"name":"f","parameters":{`+defs+`,"type":"object","properties":{"next":{"$ref":"#/$defs/node"}}}}}]`)
	if !errors.Is(c.CheckHostedInput([]byte(body), "cn", "kimi-k2", 0), ErrLossyConversion) {
		t.Fatal("recursive schema accepted for routed Kimi")
	}
}

func TestFidelityNativeToolRefs(t *testing.T) {
	c := &Client{}
	const schema = `{"$defs":{"a/b":{"type":"integer","minimum":9007199254740993}},"properties":{"$ref":{"items":{"$ref":"#/$defs/a~1b"}},"x":{"default":{"$ref":"literal"},"$ref":"#/$defs/a~1b"}}}`
	for _, realm := range []string{"cn", "global"} {
		body := []byte(`{"model":"kimi-k2","tools":[{"type":"function","name":"f","parameters":` + schema + `}],"parallel_tool_calls":true,"max_output_tokens":123}`)
		out, _, _, err := c.prepareBody(body, realm, "", "", "", "", &ChatBehavior{})
		if err != nil {
			t.Fatal(err)
		}
		if err := c.CheckHostedInput(body, realm, "kimi-k2", 0); err != nil {
			t.Fatal(err)
		}
		var got map[string]json.RawMessage
		if err := json.Unmarshal(out, &got); err != nil || string(got["parallel_tool_calls"]) != "true" {
			t.Fatal(string(out))
		}
		want := schema
		if realm == "cn" {
			want = `{"properties":{"$ref":{"items":{"type":"integer","minimum":9007199254740993}},"x":{"default":{"$ref":"literal"},"type":"integer","minimum":9007199254740993}}}`
		}
		assertToolJSON(t, got["tools"], `[{"type":"function","function":{"name":"f","parameters":`+want+`}}]`)
	}
}
