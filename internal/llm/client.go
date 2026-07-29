package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/dataagent/dataagent/internal/config"
	"github.com/dataagent/dataagent/internal/types"
)

// Client LLM 客户端,兼容 OpenAI Chat Completions 协议
// 支持 OpenAI / Azure / 本地部署模型(vLLM, Ollama 等)
type Client struct {
	cfg    config.LLMConfig
	http   *http.Client
}

func NewClient(cfg config.LLMConfig) *Client {
	return &Client{
		cfg: cfg,
		http: &http.Client{
			Timeout: time.Duration(cfg.Timeout) * time.Second,
		},
	}
}

// chatRequest OpenAI Chat Completions 请求体
type chatRequest struct {
	Model       string         `json:"model"`
	Messages    []types.Message `json:"messages"`
	Temperature float64        `json:"temperature"`
	MaxTokens   int            `json:"max_tokens,omitempty"`
	Tools       []toolDef      `json:"tools,omitempty"`
	ToolChoice  interface{}    `json:"tool_choice,omitempty"`
}

type toolDef struct {
	Type     string         `json:"type"` // function
	Function toolFunction   `json:"function"`
}

type toolFunction struct {
	Name        string                 `json:"name"`
	Description string                 `json:"description"`
	Parameters  map[string]interface{} `json:"parameters"`
}

// chatResponse OpenAI Chat Completions 响应体
type chatResponse struct {
	Choices []struct {
		Message      types.Message `json:"message"`
		FinishReason string        `json:"finish_reason"`
	} `json:"choices"`
	Usage struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
		TotalTokens      int `json:"total_tokens"`
	} `json:"usage"`
}

// Chat 发起一次对话请求
func (c *Client) Chat(ctx context.Context, messages []types.Message, tools []types.Tool) (types.Message, error) {
	req := chatRequest{
		Model:       c.cfg.Model,
		Messages:    messages,
		Temperature: c.cfg.Temperature,
		MaxTokens:   c.cfg.MaxTokens,
	}
	for _, t := range tools {
		req.Tools = append(req.Tools, toolDef{
			Type: "function",
			Function: toolFunction{
				Name:        t.Name,
				Description: t.Description,
				Parameters:  t.Parameters,
			},
		})
	}

	body, err := json.Marshal(req)
	if err != nil {
		return types.Message{}, fmt.Errorf("序列化请求失败: %w", err)
	}

	url := c.cfg.APIBase + "/chat/completions"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return types.Message{}, fmt.Errorf("创建请求失败: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)

	resp, err := c.http.Do(httpReq)
	if err != nil {
		return types.Message{}, fmt.Errorf("调用 LLM 失败: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return types.Message{}, fmt.Errorf("读取响应失败: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return types.Message{}, fmt.Errorf("LLM 返回错误 %d: %s", resp.StatusCode, string(respBody))
	}

	var chatResp chatResponse
	if err := json.Unmarshal(respBody, &chatResp); err != nil {
		return types.Message{}, fmt.Errorf("解析响应失败: %w", err)
	}

	if len(chatResp.Choices) == 0 {
		return types.Message{}, fmt.Errorf("LLM 未返回内容")
	}

	return chatResp.Choices[0].Message, nil
}

// MockChat 本地模拟对话,用于无 API Key 环境下的演示与测试
func (c *Client) MockChat(ctx context.Context, messages []types.Message, tools []types.Tool) (types.Message, error) {
	// 模拟 Agent 推理:根据最后一条 user 消息返回结果
	var lastUserMsg string
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].Role == "user" {
			lastUserMsg = messages[i].Content
			break
		}
	}

	reply := fmt.Sprintf("[Mock LLM] 已分析需求: %q\n基于 Agent 推理框架,已生成对应方案。", truncate(lastUserMsg, 80))
	return types.Message{
		Role:    "assistant",
		Content: reply,
	}, nil
}

func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "..."
}
