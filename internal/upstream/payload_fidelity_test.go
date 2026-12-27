package upstream

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/auth"
	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
)

func TestFidelityPrivacyRejectsBeforeSend(t *testing.T) {
	c := testClient(func(r *http.Request) (*http.Response, error) { t.Fatal("unexpected transport"); return nil, nil })
	c.SanitizeFingerprints.Store(true)
	for _, body := range []string{`null`, `{"messages":[{"role":"system","content":"X-Anthropic-Billing-Header: private"}]}`, `{"tools":[{"function":{"description":"cc_entrypoint=private;"}}]}`} {
		_, status, b, err := c.ChatStream(globalAuth(), []byte(body), "", ChatMeta{Behavior: &ChatBehavior{}})
		var ue *Error
		if status != 400 || !errors.Is(err, ErrLossyConversion) || !errors.As(err, &ue) || ue.Kind != ErrBadParams || strings.Contains(string(b), "private") {
			t.Fatal(status, string(b), err)
		}
	}
}

func TestFidelityChatRoles(t *testing.T) {
	resetRedact()
	defer resetRedact()
	SetRedact(true, []string{"masked-word"}, nil)
	const identity = "Main branch (topic)"
	for _, a := range []*auth.Auth{{UID: "c1", AccessToken: "mock"}, globalAuth()} {
		for _, head := range []string{"", `{"role":"developer","content":"priority"},`, `{"role":"system","content":"one"},{"role":"system","content":"two"},`} {
			body := `{"model":"glm-5.2","messages":[` + head + `{"role":"user","content":"Main branch (topic) masked-word"}],"tools":[{"type":"function","function":{"name":"read","description":"Main branch (topic)"}}]}`
			var sent []byte
			c := testClient(func(r *http.Request) (*http.Response, error) {
				var src io.Reader = r.Body
				if r.Header.Get("Content-Encoding") == "gzip" {
					src = gzipReader(src)
				}
				sent, _ = io.ReadAll(src)
				return jsonResp(400, `{"code":11128,"msg":"blocked by security policy"}`), nil
			})
			c.SanitizeFingerprints.Store(true)
			c.GlobalEnabled, c.ChatBaseGlobal = true, "https://fake.example"
			_, status, _, err := c.ChatStream(a, []byte(body), "", ChatMeta{Behavior: &ChatBehavior{Policy: livecfg.Narration}})
			if err == nil || status != 400 {
				t.Fatal(status, err)
			}
			var want, got struct {
				Messages []struct{ Role, Content string }
			}
			if json.Unmarshal([]byte(body), &want) != nil || json.Unmarshal(sent, &got) != nil || len(want.Messages) != len(got.Messages) || strings.Contains(string(sent), "masked-word") || strings.Count(string(sent), identity) != 2 {
				t.Errorf("%s: unexpected payload %s", a.Realm(), sent)
				continue
			}
			for i, m := range want.Messages {
				if got.Messages[i].Role != m.Role || (m.Role != "user" && got.Messages[i].Content != m.Content) {
					t.Errorf("%s: message %d: %+v", a.Realm(), i, got.Messages)
				}
			}
		}
	}
}
