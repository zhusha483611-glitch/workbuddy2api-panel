package server

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
)

func TestFidelityMarkup(t *testing.T) {
	block := markupFixture("", "pwd")
	history := strings.Replace(narrateReqMessages, "read_file", "exec_command", 1)
	for _, path := range []string{"stream", "pseudo", "sync"} {
		for _, tc := range []struct {
			name, extra, text, finish string
			convert                   bool
		}{
			{"native", declaredToolsBody, block, "stop", false},
			{"examples", declaredToolsBody, "```json\n{\"name\":\"exec_command\"}\n```\n<tool_call>pwd</tool_call>\n" + residueText, "stop", false},
			{"granted", declaredToolsBody, block, "stop", true},
			{"history", "", block, "stop", false},
			{"named", declaredToolsBody + `,"tool_choice":{"type":"function","function":{"name":"exec_command"}}`, block, "stop", true},
			{"serial", declaredToolsBody + `,"parallel_tool_calls":false`, block + block, "stop", false},
			{"batch", declaredToolsBody, block + markupFixtureNamed("", "other", "pwd"), "stop", false},
			{"residue", declaredToolsBody, residueText, "stop", false},
			{"other", narrateTools, block, "stop", false},
			{"none", declaredToolsBody + `,"tool_choice":"none"`, block, "stop", false},
			{"object", declaredToolsBody + `,"tool_choice":{"type":"none"}`, block, "stop", false},
			{"length", declaredToolsBody, block, "length", false},
			{"filter", declaredToolsBody, block, "content_filter", false},
			{"code", declaredToolsBody, "```xml\n" + block + "\n```", "stop", false},
			{"partial", declaredToolsBody, block + "<｜｜DSML｜｜ calls>", "stop", false},
		} {
			t.Run(path+"/"+tc.name, func(t *testing.T) {
				raw := strings.Replace(markupUpstreamSSE(tc.text), `"stop"`, `"`+tc.finish+`"`, 1)
				h, reqs := fidelityHandler(t, false, raw)
				h.cfg.PseudoStream = path == "pseudo"
				if tc.name != "native" && tc.name != "examples" {
					h.cfg.Policy = livecfg.Markup
				}
				fields := history
				if tc.extra != "" {
					fields += "," + tc.extra
				}
				out := fidelityPost(t, h, "/v1/chat/completions", fmt.Sprintf(`{"model":"deepseek-v4.1-flash","stream":%t,%s}`, path != "sync", fields))
				want, _ := json.Marshal(tc.text)
				finish := tc.finish
				if tc.convert {
					finish = "tool_calls"
					want = []byte(`"name":"exec_command"`)
				}
				if len(*reqs) != 1 || !strings.Contains(out, string(want)) || strings.Contains(out, `"tool_calls":[`) != tc.convert || strings.Count(out, `"finish_reason":"`+finish+`"`) != 1 || tc.convert && strings.Contains(out, "DSML") {
					t.Fatalf("requests=%d: %s", len(*reqs), out)
				}
			})
		}
	}
}
