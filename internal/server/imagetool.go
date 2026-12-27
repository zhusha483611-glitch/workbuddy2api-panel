// imagetool.go Responses 托管的 image_generation 工具执行器。
//
// OpenAI 的 image_generation 是**服务端工具**：客户端只声明 {"type":"image_generation"}，
// 出图由服务方执行，结果以 output item {"type":"image_generation_call","result":<base64>}
// 回报。本网关上游只有 chat-completions 与 /v2/images，所以分三步：
//
//  1. 探测：把 image_generation 当普通 function 送上去（非流式聚合），让**模型自己写
//     提示词**——用户那句「画个适合中秋的电梯广告图」不是给画图模型的提示词；
//  2. 出图：网关走自己的出图管道（imageGenerate，含选号/记账），取字节转 base64；
//  3. 交付：成品作为 image_generation_call 补进回程 output（非流式插 output 头部、
//     流式在 response.created 之后补 output_item.added/done），模型只收到配对的工具状态。
//
// shortcut: 一个请求只出一张、只探一轮（与 images 端点拒绝 n>1 同口径）；出图 15~20s
// 全在响应开始之前，客户端要靠自己的超时兜住。要多张/多轮再上流内嗅探。
package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"

	"github.com/misakano7545/workbuddy2api-panel/internal/upstream"
)

const imageToolName = "image_generation"

// imageCallItem 成品 → Responses 的 image_generation_call 输出项。result 是 base64
// （OpenAI 就这个形状），status 恒 completed —— 到这一步图已经拿到了。
func imageCallItem(id, prompt, b64 string) map[string]any {
	return map[string]any{
		"id":             id,
		"type":           imageToolName + "_call",
		"status":         "completed",
		"result":         b64,
		"revised_prompt": prompt,
	}
}

// imageResultB64 出图回执 → base64：回 b64_json 的模型直接用，回签名直链的取一次字节。
func imageResultB64(ctx context.Context, raw []byte) (string, error) {
	var env struct {
		Data []struct {
			URL string `json:"url"`
			B64 string `json:"b64_json"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return "", err
	}
	if len(env.Data) == 0 {
		return "", errNoImageData
	}
	if env.Data[0].B64 != "" {
		return env.Data[0].B64, nil
	}
	if env.Data[0].URL == "" {
		return "", errNoImageData
	}
	b, err := fetchMedia(ctx, env.Data[0].URL, mediaFetchMax) // 签名直链 12h 有效，取一次就够
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(b), nil
}

var errNoImageData = errors.New("出图回执里没有图片")
var errHostedImageUnavailable = errors.New("hosted image generation model is unavailable")

// 探测失败不能重放；真正出图失败则以配对的工具结果告知模型。
func (h *Handler) imageAugment(ctx context.Context, chat []byte, realm string) (hostedResult, error) {
	imageRealm, model, err := h.imageModel("")
	if err != nil || h.cfg.Upstream.ModelGone(imageRealm, model) {
		return hostedResult{}, errHostedImageUnavailable
	}
	var obj map[string]any
	if err := decodeRequestObject(chat, &obj); err != nil {
		return hostedResult{}, err
	}
	msgs, _ := obj["messages"].([]any)
	calls, probe, _, err := h.hostedProbe(ctx, obj, msgs, realm, imageToolName)
	if err != nil || len(calls) == 0 {
		return hostedResult{answer: probe}, err
	}
	// Charge only if the complete success receipt (larger than failure) fits.
	next := append(msgs, probe.message, toolResultMsg(calls[0].ID, `{"status":"completed"}`))
	for _, c := range calls[1:] {
		next = append(next, toolResultMsg(c.ID, `{"status":"skipped","reason":"image_limit"}`))
	}
	if !upstream.ValidChatHistory(next) {
		return hostedResult{}, errors.New("invalid image tool history")
	}
	body, err := h.hostedReceipt(obj, next, realm, probe, false)
	if err != nil {
		return hostedResult{}, err
	}
	prompt := calls[0].Query
	raw, err := h.imageGenerate(ctx, imageRealm, model, prompt)
	var b64 string
	if err == nil && ctx.Err() == nil {
		b64, err = imageResultB64(ctx, raw)
	}
	if ctx.Err() != nil {
		return hostedResult{}, ctx.Err()
	}
	if err != nil {
		next[len(msgs)+1] = toolResultMsg(calls[0].ID, `{"status":"failed"}`)
		body, err = h.hostedBody(obj, next)
		return hostedResult{body: body}, err
	}
	return hostedResult{body: body, items: []any{imageCallItem(calls[0].ID, prompt, b64)}}, nil
}
