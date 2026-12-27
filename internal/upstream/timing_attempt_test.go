package upstream

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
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
				want = []int{307, 200}
			case "rejected-redirect":
				c.HTTP.CheckRedirect = func(*http.Request, []*http.Request) error { return errors.New("reject") }
				want = []int{307}
			}
			rc, _, _, err := c.ChatStreamContext(ctx, &auth.Auth{UID: "u"}, []byte(attemptRequest), "", meta, nil)
			if rc != nil {
				rc.Close()
				rc.Close()
			}
			if (err == nil) != (name == "redirect") || sent != len(want) || len(events) != len(want) {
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
			if req.URL.Path == chatCompletionsPath {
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
	rc, _, _, err := c.ChatStreamContext(t.Context(), &auth.Auth{UID: "u"}, []byte(attemptRequest), "", ChatMeta{Behavior: &ChatBehavior{Observe: func(v ChatTiming) { got = append(got, v) }}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.ReadAll(rc)
	rc.Close()
	if err != nil || len(got) != 2 || got[0].Status != 307 || got[1].Status != 200 || got[1].TotalTokens == nil || *got[1].TotalTokens != 9 {
		t.Fatalf("err=%v got=%+v", err, got)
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
