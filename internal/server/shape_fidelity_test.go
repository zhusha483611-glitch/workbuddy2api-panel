package server

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/misakano7545/workbuddy2api-panel/internal/livecfg"
)

func TestFidelityShape(t *testing.T) {
	img := shapeImageMsg("img:" + strings.Repeat("x", 400))
	body := `{"model":"m","messages":[` + img + `,` + img + `]}`
	for _, grant := range []livecfg.Policy{0, livecfg.History} {
		for _, tc := range []struct {
			bytes          int64
			images, status int
		}{
			{int64(len(body)), 2, 200}, {int64(len(body) - 1), 2, 413}, {4096, 1, 413},
		} {
			h, reqs := fidelityHandler(t, false, testSeg2Text)
			h.cfg.Policy = grant
			h.cfg.Shape = ShapeOptions{MaxBytes: tc.bytes, MaxImages: tc.images}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body)))
			if w.Code != tc.status {
				t.Errorf("grant=%d limits=%+v: code=%d", grant, tc, w.Code)
			}
			if tc.status == 413 {
				if len(*reqs) != 0 {
					t.Errorf("over budget: %d requests", len(*reqs))
				}
			} else if len(*reqs) != 1 || strings.Count((*reqs)[0], "img:") != 2 {
				t.Errorf("lost image: %v", *reqs)
			}
		}
	}
}
