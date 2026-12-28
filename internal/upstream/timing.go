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
	Status                          int  // 0: transport failure before headers
	FrameError                      bool // HTTP 200 with a business error frame
	HasOutput                       bool // output before an error frame is not a rejection
	Done                            bool // explicit [DONE], distinct from a raw finish_reason
	Finish                          string
	PromptTokens, CompletionTokens  *int64
	CacheHitTokens, CacheMissTokens *int64
	TotalTokens                     *int64
	Credit                          *float64
	Elapsed, TTFB                   time.Duration // RoundTrip 到关流、首个 data 帧；未收到帧时 TTFB 为零。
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
	v.Elapsed = v.Do
	if err != nil || resp == nil {
		tr.observe(v)
		return resp, err
	}
	v.Status = resp.StatusCode
	if resp.Body == nil {
		tr.observe(v)
	} else {
		resp.Body = &attemptBody{ReadCloser: resp.Body, timing: v, observe: tr.observe, start: start}
	}
	return resp, err
}

// Observe below the idle monitor so its bounded tail drain also sees usage.
type attemptBody struct {
	io.ReadCloser
	mu         sync.Mutex
	timing     ChatTiming
	observe    func(ChatTiming)
	start      time.Time
	reportOnce sync.Once
	line       []byte
	skip       bool
	compact    bool
	strStart   int
	escaped    bool
	closeOnce  sync.Once
	closeErr   error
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
	// Close 必须等排空协程的读错误回调记完账，才能让请求归档。
	b.reportOnce.Do(func() {
		b.mu.Lock()
		if len(b.line) != 0 {
			b.endLine()
		}
		fn, v := b.observe, b.timing
		b.observe = nil
		b.line = nil
		b.mu.Unlock()
		if fn != nil {
			v.Elapsed = time.Since(b.start)
			fn(v)
		}
	})
}

// shortcut: 压缩长字符串后仍超过 1 MiB 的单行不采信；若上游改用超大数组帧，换流式解析。
const maxAttemptLine = 1 << 20

func (b *attemptBody) consume(p []byte) {
	// HTTP 错误体可能是跨行 JSON 而非 SSE；ChatStreamContext 最多读取 1 MiB。
	if b.timing.Status >= 400 {
		b.line = append(b.line, p...)
		return
	}
	for !b.timing.Done && len(p) > 0 {
		line, rest, complete := bytes.Cut(p, []byte{'\n'})
		if !b.compact && len(line)+len(b.line) > maxAttemptLine {
			// 大帧可能把正文与账单放在同一行。只压缩观测副本，原始流照常交付。
			prev := b.line
			b.line, b.compact = b.line[:0], true
			b.appendCompact(prev)
		}
		if b.compact {
			b.appendCompact(line)
		} else {
			b.line = append(b.line, line...)
		}
		if complete {
			b.endLine()
		}
		p = rest
	}
}

// 超长 JSON 字符串在计量中只需知道非空。跨 Read 识别转义引号，不能把正文当成 usage。
func (b *attemptBody) appendCompact(p []byte) {
	const maxString = 4096
	for _, c := range p {
		if b.skip || len(b.line) >= maxAttemptLine {
			b.skip = true
			return
		}
		if b.strStart == 0 {
			b.line = append(b.line, c)
			if c == '"' {
				b.strStart = len(b.line)
			}
			continue
		}
		if !b.escaped && c == '"' {
			if len(b.line)-b.strStart > maxString {
				b.line = append(b.line[:b.strStart], '~')
			}
			b.line = append(b.line, c)
			b.strStart = 0
			continue
		}
		b.escaped = !b.escaped && c == '\\'
		if len(b.line)-b.strStart <= maxString {
			b.line = append(b.line, c)
		}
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

func attemptTokens(raw json.RawMessage) *int64 {
	if len(raw) == 0 {
		return nil
	}
	if n := attemptNumber[int64](raw); n != nil && *n >= 0 {
		return n
	}
	// Some upstreams encode integral counters as 20.0.
	if n := attemptNumber[float64](raw); n != nil && *n >= 0 && *n < math.MaxInt64 && math.Trunc(*n) == *n {
		return new(int64(*n))
	}
	return nil
}

func (b *attemptBody) endLine() {
	line := b.line
	b.line = b.line[:0]
	b.compact, b.strStart, b.escaped = false, 0, false
	if b.skip {
		b.skip = false
		return
	}
	if b.timing.Status >= 400 {
		if data := bytes.TrimSpace(line); bytes.HasPrefix(data, []byte("{")) {
			b.observeData(data)
			return
		}
		for part := range bytes.SplitSeq(line, []byte{'\n'}) {
			b.observeLine(part)
		}
		return
	}
	b.observeLine(line)
}

func (b *attemptBody) observeLine(line []byte) {
	data, ok := bytes.CutPrefix(line, []byte("data:"))
	if !ok || b.timing.Done {
		return
	}
	if bytes.Equal(bytes.TrimSpace(data), []byte("[DONE]")) {
		b.timing.Done = true
		return
	}
	if b.timing.TTFB == 0 {
		b.timing.TTFB = time.Since(b.start)
	}
	b.observeData(data)
}

func (b *attemptBody) observeData(data []byte) {
	checkError := b.timing.Status == http.StatusOK && (bytes.Contains(data, []byte(`"error"`)) || bytes.Contains(data, []byte(`"code"`)))
	checkOutput := !b.timing.HasOutput && (b.timing.Status >= 400 || checkError || bytes.Contains(data, []byte(`"choices"`)) || bytes.Contains(data, []byte(`"generated"`)))
	if !checkError && !checkOutput && !bytes.Contains(data, []byte(`"usage"`)) && !bytes.Contains(data, []byte(`"finish_reason"`)) {
		return
	}
	for _, part := range SplitConcatenatedJSON(string(data)) {
		if checkError || checkOutput {
			var obj map[string]any
			if json.Unmarshal([]byte(part), &obj) == nil {
				if checkError && streamFrameError(obj, part) != nil {
					b.timing.FrameError = true
				}
				if checkOutput && !b.timing.HasOutput {
					// 错误信封可能在顶层或嵌套字段报告已生成；正常帧不能把 role 或 usage 当输出。
					if b.timing.Status >= 400 || b.timing.FrameError {
						b.timing.HasOutput = HasGenerationEvidence(obj)
					} else {
						b.timing.HasOutput = HasGenerationEvidence(obj["choices"]) || obj["generated"] == true
					}
				}
			}
		}
		var frame struct {
			Choices []struct {
				Finish string `json:"finish_reason"`
			} `json:"choices"`
			Usage json.RawMessage `json:"usage"`
		}
		// choices 类型错误不影响同一对象内独立、可验证的 usage。
		if err := json.Unmarshal([]byte(part), &frame); err == nil && len(frame.Choices) > 0 && frame.Choices[0].Finish != "" {
			b.timing.Finish = frame.Choices[0].Finish
		}
		var u struct {
			Total      json.RawMessage `json:"total_tokens"`
			Prompt     json.RawMessage `json:"prompt_tokens"`
			Completion json.RawMessage `json:"completion_tokens"`
			Credit     json.RawMessage `json:"credit"`
			Hit        json.RawMessage `json:"prompt_cache_hit_tokens"`
			Miss       json.RawMessage `json:"prompt_cache_miss_tokens"`
		}
		if len(frame.Usage) == 0 || json.Unmarshal(frame.Usage, &u) != nil {
			continue
		}
		// 与 continueReader 一致：段内 prompt 取最新，输出和积分按帧累加。
		v := &b.timing
		prompt, completion := attemptTokens(u.Prompt), attemptTokens(u.Completion)
		if prompt != nil {
			v.PromptTokens = prompt
		}
		multi := completion != nil && v.CompletionTokens != nil
		if completion != nil {
			if multi && *v.CompletionTokens <= math.MaxInt64-*completion {
				*completion += *v.CompletionTokens
			}
			v.CompletionTokens = completion
		}
		total := attemptTokens(u.Total)
		if total != nil {
			v.TotalTokens = total
		}
		if (total == nil || multi) && (prompt != nil || completion != nil) && v.PromptTokens != nil && v.CompletionTokens != nil && *v.PromptTokens <= math.MaxInt64-*v.CompletionTokens {
			v.TotalTokens = new(*v.PromptTokens + *v.CompletionTokens)
		}
		hit := attemptTokens(u.Hit)
		// 对齐客户端缓存别名的优先级，兼容占位零值和嵌套的真实命中数。
		if bytes.Contains(frame.Usage, []byte(`"cached_tokens"`)) || bytes.Contains(frame.Usage, []byte(`"cache_read_input_tokens"`)) {
			var usage map[string]any
			if json.Unmarshal(frame.Usage, &usage) == nil {
				if n, ok := bestUsageCacheHitTokens(usage); ok && n < math.MaxInt64 && math.Trunc(n) == n {
					hit = new(int64(n))
				}
			}
		}
		if hit != nil {
			v.CacheHitTokens = hit
		}
		if miss := attemptTokens(u.Miss); miss != nil {
			v.CacheMissTokens = miss
		}
		if credit := attemptNumber[float64](u.Credit); credit != nil && *credit >= 0 {
			if v.Credit != nil {
				*credit += *v.Credit
			}
			if !math.IsInf(*credit, 0) {
				v.Credit = credit
			}
		}
	}
}
