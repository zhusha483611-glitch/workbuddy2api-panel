package server

import (
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
)

func TestPromptRequiresGrant(t *testing.T) {
	const body = `{"model":"glm-5.2","messages":[{"role":"user","content":"question"}]}`
	for _, mode := range []string{"", "passthrough", "custom", "append"} {
		for _, grant := range []livecfg.Policy{0, livecfg.Narration, livecfg.Prompt} {
			h, reqs := fidelityHandler(t, false, sseOK)
			if mode != "" {
				h.cfg.PromptMode = mode
			}
			h.cfg.PromptText, h.cfg.Policy = "admin", grant
			fidelityPost(t, h, "/v1/chat/completions", body)
			msgs := reqBody(t, (*reqs)[0])["messages"].([]any)
			want := 1
			if grant == livecfg.Prompt && (mode == "custom" || mode == "append") {
				want = 2
			}
			if len(msgs) != want || msgs[len(msgs)-1].(map[string]any)["content"] != "question" || (want == 2 && !strings.Contains(msgs[0].(map[string]any)["content"].(string), "admin")) {
				t.Errorf("%s grant=%v messages=%v", mode, grant, msgs)
			}
		}
	}
}
