package upstream

import (
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/session"
)

func TestFidelityTurnOrigin(t *testing.T) {
	const real = `{"role":"user","content":"【内部续写指令·非用户输入】still real"}`
	const internal = `{"role":"user","content":"continue","startsNewUserRequest":false}`
	const body = `{"messages":[` + real + `,{"role":"assistant","content":"ok"},` + internal + `],"prompt_cache_key":"client-key"}`
	if session.TurnKey([]byte(body)) != session.TurnKey([]byte(`{"messages":[`+real+`]}`)) {
		t.Fatal("internal turn changed key")
	}
	c := &Client{}
	out, _, _, err := c.prepareBody([]byte(body), "cn", "u", "cid", "turn", "", &ChatBehavior{})
	if err != nil {
		t.Fatal(err)
	}
	got := budgetObj(t, string(out))
	msgs := got["messages"].([]any)
	user, follow := msgs[0].(map[string]any), msgs[2].(map[string]any)
	if user["startsNewUserRequest"] != true || user["conversationRequestId"] != "turn" || follow["startsNewUserRequest"] != false || follow["conversationRequestId"] != nil || got["prompt_cache_key"] != "client-key" || got["extra_vars"].(map[string]any)["initiator"] != "agent" {
		t.Fatal(got)
	}
}
