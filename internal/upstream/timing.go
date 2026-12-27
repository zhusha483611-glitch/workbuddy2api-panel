// timing.go 上游调用的分段耗时观测（纯观测：不参与任何判定、重试或账号处置）。
//
// 为什么需要：日志里的 TTFB 语义是「首个 SSE 帧 − 请求进 handler」，把选号、请求体准备、
// 建连、上游首字节、SSE 解析揉成一个数，归因不了——直接拿它对比 curl 的
// time_starttransfer 会系统性偏高（实测差 0.5s 量级）。本文件把那段时间拆成：
//
//	Prep 本地准备（脱敏 / effort 注入 / 缓存键 / 建请求对象）
//	Do   上游 Do 往返（含建连 + 首字节）；global 的路径 fallback 逐次累加
//
// 耗时零值 = 未测量（不是 0ms）。Observe 独立于耗时出参。
package upstream

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptrace"
	"sync"
	"sync/atomic"
	"time"

	"github.com/misakano7545/workbuddy2api-panel/internal/auth"
)

// ChatTiming 单次上游 chat 调用的分段耗时。
type ChatTiming struct {
	Prep time.Duration // 本地请求体准备
	Do   time.Duration // 上游 Do（含建连/首字节；路径 fallback 累加）
	// RequestedEffort 客户端原始请求的思考档位（reasoning_effort / reasoningEffort
	// 原值，snake 优先）；未携带 → 空。不含网关补的默认档（injectThinking 之后
	// 两者就分不开了，故在注入前抓取）。
	RequestedEffort string
	// Effort 本次实际生效的思考档位（客户端携带过 reasoning_effort 才有值；未携带/未知
	// 模型/未知档位 → 空）。改写可能把它换成模型支持的最近档，行里显示的就是生效值。
	Effort string
	// Observe only: raw HTTP result and reported model metadata, never response text.
	Status      int // 0: transport failure before headers
	Finish      string
	TotalTokens *int64
	Credit      *float64
}

// Total 返回已测量的分段合计（未测量的段为零值，不计入）。
func (t ChatTiming) Total() time.Duration { return t.Prep + t.Do }

// dispatchChat keeps the account route in do. Select the credential transport
// before wrapping it, and never mutate the shared client or its redirect policy.
func (c *Client) dispatchChat(req *http.Request, a *auth.Auth, observe func(ChatTiming), timing ChatTiming) (*http.Response, error) {
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	if observe == nil && c.BeforeDispatch == nil {
		return c.do(req, a, true)
	}
	if c.BeforeDispatch != nil {
		c.BeforeDispatch(req.Context(), a.UID)
	}
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	client := *c.clientFor(c.chatHTTP(), a)
	exit := Client{ChatHTTP: &client, ProxyPool: c.ProxyPool}
	if observe == nil {
		return exit.do(req, a, true)
	}
	tr := &chatTransport{base: client.Transport, observe: observe, timing: timing}
	if tr.base == nil {
		tr.base = http.DefaultTransport
	}
	client.Transport = tr
	if c.ProxyPool == nil {
		return exit.do(req, a, true)
	}
	// A bound proxy replaces client.Transport. GetConn distinguishes its actual
	// connection attempt from local routing failures. Direct routes still use tr.
	var connected atomic.Pointer[time.Time]
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), &httptrace.ClientTrace{GetConn: func(string) {
		start := time.Now()
		connected.CompareAndSwap(nil, &start)
	}}))
	resp, err := exit.do(req, a, true)
	if start := connected.Load(); !tr.used && start != nil {
		// net/http retains closed redirect responses on the final request.
		// Only the aggregate header latency is available through ProxyPool.Do.
		var redirects []int
		for r := resp; r != nil && r.Request != nil && r.Request.Response != nil; r = r.Request.Response {
			redirects = append(redirects, r.Request.Response.StatusCode)
		}
		for i := len(redirects) - 1; i >= 0; i-- {
			v := tr.timing
			v.Status = redirects[i]
			observe(v)
			tr.timing.Prep = 0
		}
		tr.record(resp, err, *start)
	}
	return resp, err
}

type chatTransport struct {
	base    http.RoundTripper
	timing  ChatTiming
	observe func(ChatTiming)
	used    bool
}

func (tr *chatTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	tr.used = true
	if err := req.Context().Err(); err != nil {
		if req.Body != nil {
			req.Body.Close()
		}
		return nil, err
	}
	start := time.Now()
	resp, err := tr.base.RoundTrip(req)
	tr.record(resp, err, start)
	return resp, err
}

func (tr *chatTransport) record(resp *http.Response, err error, start time.Time) {
	v := tr.timing
	tr.timing.Prep = 0 // Redirects reuse the prepared request.
	v.Do = max(time.Since(start), time.Nanosecond)
	if err != nil || resp == nil {
		tr.observe(v)
		return
	}
	v.Status = resp.StatusCode
	if resp.Body == nil {
		tr.observe(v)
		return
	}
	resp.Body = &attemptBody{ReadCloser: resp.Body, timing: v, observe: tr.observe}
}

// Observe below the idle monitor so its bounded tail drain also sees usage.
type attemptBody struct {
	io.ReadCloser
	mu        sync.Mutex
	timing    ChatTiming
	observe   func(ChatTiming)
	line      []byte
	skip      bool
	closeOnce sync.Once
	closeErr  error
}

func (b *attemptBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.mu.Lock()
	if b.observe != nil {
		b.consume(p[:n])
		if err != nil {
			b.endLine()
		}
	}
	b.mu.Unlock()
	if err != nil && err != io.EOF {
		b.report()
	}
	return n, err
}

func (b *attemptBody) Close() error {
	b.closeOnce.Do(func() {
		b.closeErr = b.ReadCloser.Close()
		b.report()
	})
	return b.closeErr
}

func (b *attemptBody) report() {
	b.mu.Lock()
	if b.observe != nil && len(b.line) != 0 {
		b.endLine()
	}
	fn, v := b.observe, b.timing
	b.observe = nil
	b.line = nil
	b.mu.Unlock()
	if fn != nil {
		fn(v)
	}
}

const maxAttemptLine = 1 << 20

func (b *attemptBody) consume(p []byte) {
	for len(p) > 0 {
		line, rest, complete := bytes.Cut(p, []byte{'\n'})
		if len(line)+len(b.line) > maxAttemptLine {
			b.skip = true
		}
		if !b.skip {
			b.line = append(b.line, line...)
		}
		if complete {
			b.endLine()
		}
		p = rest
	}
}

func (b *attemptBody) endLine() {
	line := bytes.TrimSpace(b.line)
	b.line = b.line[:0]
	if b.skip {
		b.skip = false
		return
	}
	data, ok := bytes.CutPrefix(line, []byte("data:"))
	if !ok {
		data = line
	}
	if !bytes.Contains(data, []byte(`"usage"`)) && !bytes.Contains(data, []byte(`"finish_reason"`)) {
		return
	}
	for _, part := range SplitConcatenatedJSON(string(data)) {
		var frame struct {
			Choices []struct {
				Finish string `json:"finish_reason"`
			} `json:"choices"`
			Usage struct {
				Total      *int64   `json:"total_tokens"`
				Prompt     *int64   `json:"prompt_tokens"`
				Completion *int64   `json:"completion_tokens"`
				Credit     *float64 `json:"credit"`
			} `json:"usage"`
		}
		if json.Unmarshal([]byte(part), &frame) != nil {
			continue
		}
		if len(frame.Choices) > 0 && frame.Choices[0].Finish != "" {
			b.timing.Finish = frame.Choices[0].Finish
		}
		u := frame.Usage
		if u.Total != nil && *u.Total >= 0 {
			b.timing.TotalTokens = u.Total
		} else if u.Total == nil && u.Prompt != nil && u.Completion != nil && *u.Prompt >= 0 && *u.Completion >= 0 && *u.Prompt <= math.MaxInt64-*u.Completion {
			total := *u.Prompt + *u.Completion
			b.timing.TotalTokens = &total
		}
		if u.Credit != nil {
			b.timing.Credit = u.Credit
		}
	}
}
