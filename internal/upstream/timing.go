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
	"sync"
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
	Status      int  // 0: transport failure before headers
	FrameError  bool // HTTP 200 with a business error frame
	Finish      string
	TotalTokens *int64
	Credit      *float64
}

// Total 返回已测量的分段合计（未测量的段为零值，不计入）。
func (t ChatTiming) Total() time.Duration { return t.Prep + t.Do }

func (c *Client) dispatchChat(req *http.Request, a *auth.Auth, behavior *ChatBehavior, timing ChatTiming) (*http.Response, error) {
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	if behavior == nil {
		return c.do(req, a, true)
	}
	return c.doWithTransport(req, a, true, func(base http.RoundTripper) http.RoundTripper {
		if base == nil {
			base = http.DefaultTransport
		}
		return &chatTransport{base: base, observe: behavior.Observe, timing: timing}
	})
}

type chatTransport struct {
	base    http.RoundTripper
	timing  ChatTiming
	observe func(ChatTiming)
}

func (tr *chatTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := req.Context().Err(); err != nil {
		if req.Body != nil {
			req.Body.Close()
		}
		return nil, err
	}
	start := time.Now()
	resp, err := tr.base.RoundTrip(req)
	// Suppress Location before net/http parses it or replays the POST, even
	// for malformed targets. ChatStreamContext rejects the original 3xx.
	if resp != nil && resp.StatusCode >= 300 && resp.StatusCode < 400 {
		resp.Header = resp.Header.Clone()
		resp.Header.Del("Location")
	}
	if tr.observe == nil {
		return resp, err
	}
	v := tr.timing
	v.Do = max(time.Since(start), time.Nanosecond)
	if err != nil || resp == nil {
		tr.observe(v)
		return resp, err
	}
	v.Status = resp.StatusCode
	if resp.Body == nil {
		tr.observe(v)
	} else {
		resp.Body = &attemptBody{ReadCloser: resp.Body, timing: v, observe: tr.observe}
	}
	return resp, err
}

// Observe below the idle monitor so its bounded tail drain also sees usage.
type attemptBody struct {
	io.ReadCloser
	mu                 sync.Mutex
	timing             ChatTiming
	observe            func(ChatTiming)
	prompt, completion *int64 // 与 continueReader 一致：段内 prompt 取最新，输出按帧累加。
	line               []byte
	skip               bool
	done               bool // [DONE] ends accounting, not the HTTP tail drain needed for connection reuse.
	closeOnce          sync.Once
	closeErr           error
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
	for !b.done && len(p) > 0 {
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

// Decode each counter separately: an invalid value is unknown, not zero.
func attemptNumber[T int64 | float64](raw json.RawMessage) *T {
	var value *T
	if len(raw) == 0 || json.Unmarshal(raw, &value) != nil {
		return nil
	}
	return value
}

func (b *attemptBody) endLine() {
	data, ok := bytes.CutPrefix(b.line, []byte("data:"))
	b.line = b.line[:0]
	if b.skip {
		b.skip = false
		return
	}
	if ok && bytes.Equal(bytes.TrimSpace(data), []byte("[DONE]")) {
		b.done = true
		return
	}
	checkError := b.timing.Status == http.StatusOK && (bytes.Contains(data, []byte(`"error"`)) || bytes.Contains(data, []byte(`"code"`)))
	if !checkError && !bytes.Contains(data, []byte(`"usage"`)) && !bytes.Contains(data, []byte(`"finish_reason"`)) {
		return
	}
	for _, part := range SplitConcatenatedJSON(string(data)) {
		if checkError {
			var obj map[string]any
			if json.Unmarshal([]byte(part), &obj) == nil && streamFrameError(obj, part) != nil {
				b.timing.FrameError = true
			}
		}
		var frame struct {
			Choices []struct {
				Finish string `json:"finish_reason"`
			} `json:"choices"`
			Usage json.RawMessage `json:"usage"`
		}
		if json.Unmarshal([]byte(part), &frame) != nil {
			continue
		}
		if len(frame.Choices) > 0 && frame.Choices[0].Finish != "" {
			b.timing.Finish = frame.Choices[0].Finish
		}
		var u struct {
			Total      json.RawMessage `json:"total_tokens"`
			Prompt     json.RawMessage `json:"prompt_tokens"`
			Completion json.RawMessage `json:"completion_tokens"`
			Credit     json.RawMessage `json:"credit"`
		}
		if len(frame.Usage) == 0 || json.Unmarshal(frame.Usage, &u) != nil {
			continue
		}
		prompt, completion := attemptNumber[int64](u.Prompt), attemptNumber[int64](u.Completion)
		if prompt != nil && *prompt >= 0 {
			b.prompt = prompt
		}
		multi := completion != nil && *completion >= 0 && b.completion != nil
		if completion != nil && *completion >= 0 {
			if multi && *b.completion <= math.MaxInt64-*completion {
				*completion += *b.completion
			}
			b.completion = completion
		}
		total := attemptNumber[int64](u.Total)
		if total != nil && *total >= 0 {
			b.timing.TotalTokens = total
		}
		if (total == nil || multi) && (prompt != nil || completion != nil) && b.prompt != nil && b.completion != nil && *b.prompt <= math.MaxInt64-*b.completion {
			b.timing.TotalTokens = new(*b.prompt + *b.completion)
		}
		if credit := attemptNumber[float64](u.Credit); credit != nil {
			if b.timing.Credit != nil {
				*credit += *b.timing.Credit
			}
			b.timing.Credit = credit
		}
	}
}
