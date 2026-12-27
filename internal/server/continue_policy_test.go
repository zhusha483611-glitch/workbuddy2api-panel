package server

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/auth"
	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
	"github.com/misakano7545/workbuddy2api-panel/internal/upstream"
)

func TestContinueReaderRequiresGrant(t *testing.T) {
	for _, tc := range []struct {
		seg, want string
		grant     livecfg.Policy
	}{
		{segBrowserComplete, "::browser-complete", livecfg.Length},
		{testSeg1Text, `"finish_reason":"length"`, livecfg.Narration},
		{segReasoningOnlyStop, `"finish_reason":"stop"`, livecfg.Length},
		{segNarrateLeadIn, "重新连接并测试下行：", livecfg.ToolOnly},
		{segToolOnlyStop, "先看完整表单。", livecfg.Narration},
		{`data: {"choices":[{"delta":{"content":"cut"}}]}` + "\n\n", "upstream_stream_interrupted", livecfg.ToolOnly},
	} {
		for _, p := range []livecfg.Policy{0, tc.grant} {
			up, reqs := fakeContinueUpstream(t, func(int) (int, string) { return 200, testSeg2Text })
			meta := upstream.ChatMeta{Behavior: &upstream.ChatBehavior{Policy: p}}
			r := newContinueReader(context.Background(), up, &auth.Auth{UID: "test"}, []byte(toolLoopBody), "", meta, io.NopCloser(strings.NewReader(tc.seg)))
			b, err := io.ReadAll(r)
			if cerr := r.Close(); cerr != nil || err != nil || !strings.Contains(string(b), tc.want) || len(*reqs) != 0 {
				t.Fatalf("policy %d: calls=%d err=%v close=%v body=%s", p, len(*reqs), err, cerr, b)
			}
		}
	}
}
