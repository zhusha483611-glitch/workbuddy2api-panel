package upstream

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/misakano7545/workbuddy2api-panel/internal/auth"
	"github.com/misakano7545/workbuddy2api-panel/internal/proxypool"
)

const attemptRequest = `{"model":"test","messages":[]}`

func TestAttemptBoundary(t *testing.T) {
	for _, name := range []string{"prepare", "url", "cancel", "dispatch", "proxy-route", "transport", "timeout", "in-flight", "http", "redirect", "rejected-redirect"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var events []ChatTiming
			meta := ChatMeta{Behavior: &ChatBehavior{Observe: func(v ChatTiming) { events = append(events, v) }}}
			sent := 0
			c := testClient(func(r *http.Request) (*http.Response, error) {
				sent++
				switch name {
				case "timeout", "in-flight":
					if name == "in-flight" {
						cancel()
					}
					<-r.Context().Done()
					return nil, r.Context().Err()
				case "http":
					return jsonResp(429, `{"error":"busy"}`), nil
				case "redirect", "rejected-redirect":
					if sent == 1 {
						res := jsonResp(307, "")
						res.Header.Set("Location", "/next")
						return res, nil
					}
					return jsonResp(200, "data: [DONE]\n\n"), nil
				default:
					return nil, errors.New("transport error")
				}
			})
			want := []int{0}
			switch name {
			case "prepare":
				meta.MaxPreparedBytes = 1
				want = nil
			case "url":
				c.ChatBaseCN = "://"
				want = nil
			case "cancel":
				cancel()
				want = nil
			case "dispatch":
				c.BeforeDispatch = func(context.Context, string) time.Duration { cancel(); return 0 }
				want = nil
			case "proxy-route":
				p, err := proxypool.New("", nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				p.Close()
				c.ProxyPool = p
				want = nil
			case "timeout":
				c.HeaderTimeout = 20 * time.Millisecond
			case "http":
				want = []int{429}
			case "redirect":
				want = []int{307}
			case "rejected-redirect":
				c.HTTP.CheckRedirect = func(*http.Request, []*http.Request) error { return errors.New("reject") }
				want = []int{307}
			}
			rc, status, _, err := c.ChatStreamContext(ctx, &auth.Auth{UID: "u"}, []byte(attemptRequest), "", meta, nil)
			if strings.HasSuffix(name, "redirect") {
				var ue *Error
				if rc != nil || status != 502 || !errors.As(err, &ue) || ue.Status != 502 || !strings.Contains(ue.Msg, "307") {
					t.Errorf("redirect status=%d err=%v", status, err)
				}
			}
			if rc != nil {
				rc.Close()
				rc.Close()
			}
			if err == nil || sent != len(want) || len(events) != len(want) {
				t.Fatalf("err=%v sent=%d events=%+v want=%v", err, sent, events, want)
			}
			for i, v := range events {
				if v.Status != want[i] || v.Do <= 0 || (i == 0) != (v.Prep > 0) || v.Finish != "" || v.Credit != nil || v.TotalTokens != nil {
					t.Fatalf("event %d: %+v", i, v)
				}
			}
		})
	}
}

func TestAttemptConcurrent(t *testing.T) {
	c := testClient(func(r *http.Request) (*http.Response, error) {
		id := r.Context().Value(attemptKey{}).(int)
		s := fmt.Sprintf(": heartbeat\r\ndata: {\"choices\":[{\"delta\":{\"content\":\"private\"},\"finish_reason\":\"length\"}]}{\"usage\":{\"total_tokens\":%d,\"credit\":0}}\r\n\ndata: [DONE]\n\n", id)
		s += "data: {\"choices\":[{\"finish_reason\":\"stop\"}],\"usage\":{\"total_tokens\":999,\"credit\":1}}\n"
		res := jsonResp(200, "")
		res.Body = io.NopCloser(iotest.OneByteReader(strings.NewReader(s)))
		return res, nil
	})
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			var events []ChatTiming
			meta := ChatMeta{Behavior: &ChatBehavior{Observe: func(v ChatTiming) { events = append(events, v) }}}
			rc, _, _, err := c.ChatStreamContext(context.WithValue(t.Context(), attemptKey{}, i), &auth.Auth{UID: "u"}, []byte(attemptRequest), "", meta, nil)
			if err != nil {
				t.Error(err)
				return
			}
			body, err := io.ReadAll(rc)
			if err != nil || !strings.Contains(string(body), "private") || len(events) != 0 {
				t.Errorf("read err=%v premature events=%v", err, events)
			}
			rc.Close()
			rc.Close()
			if len(events) != 1 || events[0].Finish != "length" || events[0].TotalTokens == nil || *events[0].TotalTokens != int64(i) || events[0].Credit == nil || *events[0].Credit != 0 {
				t.Errorf("id %d events=%+v", i, events)
			}
		})
	}
	wg.Wait()
}

type attemptKey struct{}

// ProxyPool replaces the client's RoundTripper. Drive its actual route over
// in-memory pipes only, including the local health fixture.
func TestAttemptProxyRedirect(t *testing.T) {
	var sent atomic.Int32
	base := &http.Transport{DisableKeepAlives: true, DialContext: func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go func() {
			defer server.Close()
			req, err := http.ReadRequest(bufio.NewReader(server))
			if err != nil {
				return
			}
			io.Copy(io.Discard, req.Body)
			req.Body.Close()
			if req.Method == http.MethodPost && sent.Add(1) == 1 {
				io.WriteString(server, "HTTP/1.1 307 Temporary Redirect\r\nLocation: /next\r\nContent-Length: 0\r\n\r\n")
				return
			}
			io.WriteString(server, "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\ndata: {\"usage\":{\"total_tokens\":9}}\n\n")
		}()
		return client, nil
	}}
	pool, err := proxypool.New("", base, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	s := proxypool.DefaultSettings()
	s.URL = "http://health.invalid/"
	if err = pool.Configure(s); err != nil {
		t.Fatal(err)
	}
	nodes, err := pool.Import("http://proxy.invalid:8080")
	if err != nil {
		t.Fatal(err)
	}
	if err = pool.Probe(t.Context(), nodes[0].ID); err != nil {
		t.Fatal(err)
	}
	c := testClient(func(*http.Request) (*http.Response, error) { t.Fatal("bypassed proxy"); return nil, nil })
	c.ProxyPool = pool
	c.ChatBaseCN = "http://model.invalid"
	var got []ChatTiming
	meta := ChatMeta{Behavior: &ChatBehavior{Observe: func(v ChatTiming) { got = append(got, v) }}}
	rc, _, _, err := c.ChatStreamContext(t.Context(), &auth.Auth{UID: "u"}, []byte(attemptRequest), "", meta, nil)
	if rc != nil {
		rc.Close()
	}
	var ue *Error
	if !errors.As(err, &ue) || ue.Status != 502 || sent.Load() != 1 || len(got) != 1 || got[0].Status != 307 || got[0].Do <= 0 {
		t.Errorf("redirect err=%v sent=%d got=%+v", err, sent.Load(), got)
	}
	got = nil
	rc, _, _, err = c.ChatStreamContext(t.Context(), &auth.Auth{UID: "u"}, []byte(attemptRequest), "", meta, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.ReadAll(rc)
	rc.Close()
	if err != nil || sent.Load() != 2 || len(got) != 1 || got[0].Status != 200 || got[0].TotalTokens == nil || *got[0].TotalTokens != 9 {
		t.Errorf("success err=%v got=%+v", err, got)
	}
	// Invalid headers fail inside the selected Transport, before GetConn.
	got = nil
	c.PassthroughIP = true
	_, _, _, err = c.ChatStreamContext(t.Context(), &auth.Auth{UID: "u"}, []byte(attemptRequest), "bad\nheader", meta, nil)
	if err == nil || sent.Load() != 2 || len(got) != 1 || got[0].Status != 0 || got[0].Do <= 0 {
		t.Fatalf("err=%v got=%+v", err, got)
	}
}

func TestAttemptRedirectScope(t *testing.T) {
	for _, status := range []int{301, 302, 303, 307, 308} {
		sent := 0
		c := testClient(func(*http.Request) (*http.Response, error) {
			sent++
			res := jsonResp(status, "")
			res.Header.Set("Location", "/next")
			if sent == 3 {
				return jsonResp(200, ""), nil
			}
			return res, nil
		})
		a := &auth.Auth{UID: "u"}
		rc, st, _, err := c.ChatStream(a, []byte(attemptRequest), "", ChatMeta{Behavior: &ChatBehavior{}})
		if rc != nil || err == nil || st != 502 || sent != 1 {
			t.Fatalf("%d: status=%d sent=%d err=%v", status, st, sent, err)
		}
		rc, st, _, err = c.ChatStream(a, []byte(attemptRequest), "", ChatMeta{})
		if err != nil || st != 200 || sent != 3 {
			t.Fatalf("background: status=%d sent=%d err=%v", st, sent, err)
		}
		rc.Close()
	}
}

func TestAttemptFrameError(t *testing.T) {
	for _, tc := range []struct {
		frame string
		fail  bool
	}{
		{`{"code":11140,"msg":"blocked"}`, true},
		{`{"error":{"message":"blocked"}}`, true},
		{`{"code":0}`, false},
		{`{"choices":[],"error":{}}`, false},
		{"[DONE]\n\ndata: {\"code\":11140}", false},
	} {
		c := testClient(func(*http.Request) (*http.Response, error) {
			return jsonResp(200, "data: {\"usage\":{\"total_tokens\":7}}\n\ndata: "+tc.frame+"\n\n"), nil
		})
		var events []ChatTiming
		meta := ChatMeta{Behavior: &ChatBehavior{Observe: func(v ChatTiming) { events = append(events, v) }}}
		rc, _, _, err := c.ChatStream(&auth.Auth{UID: "u"}, []byte(attemptRequest), "", meta)
		if err != nil {
			t.Fatal(err)
		}
		_, err = io.ReadAll(rc)
		rc.Close()
		if err != nil || len(events) != 1 || events[0].FrameError != tc.fail || events[0].TotalTokens == nil || *events[0].TotalTokens != 7 || events[0].Finish != "" {
			t.Errorf("%s err=%v events=%+v", tc.frame, err, events)
		}
	}
}

func TestAttemptDoneStopsReads(t *testing.T) {
	const answer = `data: {"id":"kept","choices":[{"delta":{"content":"hi"},"finish_reason":"stop"}]}`
	tail := strings.NewReader("data: {\"usage\":{\"total_tokens\":999}}\n\n")
	src := io.MultiReader(strings.NewReader(" data: [DONE]\n\n"), strings.NewReader(answer+"\r\n\r\ndata:\t[DONE] \r\n\r\n"), tail)
	var got ChatTiming
	body := &attemptBody{ReadCloser: io.NopCloser(src), observe: func(v ChatTiming) { got = v }}
	rc := monitorBody(body, time.Minute, func() {})
	resp, err := Aggregate(rc)
	if err != nil || resp["id"] != "kept" || int64(tail.Len()) != tail.Size() {
		t.Errorf("aggregate id=%v err=%v unread tail=%d", resp["id"], err, tail.Len())
	}
	rc.Close()
	if tail.Len() != 0 || got.Finish != "stop" || got.TotalTokens != nil {
		t.Fatalf("after close: unread tail=%d timing=%+v", tail.Len(), got)
	}
}

func TestAttemptConnReusedAfterDone(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "data: {\"choices\":[{\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
		w.(http.Flusher).Flush()
		time.Sleep(20 * time.Millisecond) // HTTP chunked EOF arrives after SSE [DONE].
	}))
	defer srv.Close()
	c := &Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, IdleTimeout: time.Minute}
	meta := ChatMeta{Behavior: &ChatBehavior{Observe: func(ChatTiming) {}}}
	var reused bool
	ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{GotConn: func(i httptrace.GotConnInfo) { reused = i.Reused }})
	for range 2 {
		rc, _, _, err := c.ChatStreamContext(ctx, &auth.Auth{UID: "u"}, []byte(attemptRequest), "", meta, nil)
		if err != nil {
			t.Fatal(err)
		}
		_, err = Aggregate(rc)
		rc.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
	if !reused {
		t.Fatal("second observed request did not reuse the connection")
	}
}

func TestAttemptMixedUsage(t *testing.T) {
	for _, tc := range []struct {
		usage          string
		tokens, credit bool
	}{
		{`"total_tokens":7,"credit":"unknown"`, true, false},
		{`"total_tokens":"unknown","credit":0.25`, false, true},
		{`"prompt_tokens":3,"completion_tokens":4,"credit":{}`, true, false},
		{`"prompt_tokens":false,"completion_tokens":4,"credit":0.25`, false, true},
	} {
		var b attemptBody
		b.consume([]byte(`data: {"choices":[{"finish_reason":"stop"}],"usage":{` + tc.usage + "}}\n"))
		v := b.timing
		if v.Finish != "stop" || (v.TotalTokens != nil) != tc.tokens || (tc.tokens && *v.TotalTokens != 7) ||
			(v.Credit != nil) != tc.credit || (tc.credit && *v.Credit != 0.25) {
			t.Errorf("%s: %+v", tc.usage, v)
		}
	}
}

func TestAttemptMalformedUsagePreservesFinishAndTotal(t *testing.T) {
	var b attemptBody
	b.consume([]byte(`data: {"usage":{"total_tokens":7}}
data: {"choices":[{"finish_reason":"length"}],"usage":"unknown"}
`))
	v := b.timing
	if v.Finish != "length" || v.TotalTokens == nil || *v.TotalTokens != 7 || v.Credit != nil {
		t.Fatalf("timing=%+v", v)
	}
}

func TestAttemptTail(t *testing.T) {
	for _, fail := range []bool{false, true} {
		s := "data: " + strings.Repeat("x", maxAttemptLine+1) + "\ndata: {\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":4}}\ndata: {\"usage\":{\"credit\":0.25}}"
		c := testClient(func(*http.Request) (*http.Response, error) {
			res := jsonResp(200, s)
			if fail {
				res.Body = io.NopCloser(io.MultiReader(strings.NewReader(s), iotest.ErrReader(io.ErrUnexpectedEOF)))
			}
			return res, nil
		})
		c.IdleTimeout = time.Minute
		var events []ChatTiming
		meta := ChatMeta{Behavior: &ChatBehavior{Observe: func(v ChatTiming) { events = append(events, v) }}}
		rc, _, _, err := c.ChatStreamContext(nil, &auth.Auth{UID: "u"}, []byte(attemptRequest), "", meta, nil)
		if err != nil {
			t.Fatal(err)
		}
		if fail {
			if _, err = io.ReadAll(rc); !errors.Is(err, io.ErrUnexpectedEOF) || len(events) != 1 {
				t.Fatalf("err=%v events=%v", err, events)
			}
		} else if _, err = io.CopyN(io.Discard, rc, maxAttemptLine); err != nil {
			t.Fatal(err)
		}
		rc.Close()
		rc.Close()
		if len(events) != 1 || events[0].TotalTokens == nil || *events[0].TotalTokens != 7 || events[0].Credit == nil || *events[0].Credit != 0.25 || events[0].Finish != "" {
			t.Fatalf("events=%+v", events)
		}
	}
}
