package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/dataagent/dataagent/internal/config"
	"github.com/dataagent/dataagent/internal/types"
)

// Client LLM 客户端,兼容 OpenAI Chat Completions 协议
// 支持 OpenAI / Azure / 本地部署模型(vLLM, Ollama 等)
type Client struct {
	cfg  config.LLMConfig
	http *http.Client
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
	Model       string          `json:"model"`
	Messages    []types.Message `json:"messages"`
	Temperature float64         `json:"temperature"`
	MaxTokens   int             `json:"max_tokens,omitempty"`
	Tools       []toolDef       `json:"tools,omitempty"`
	ToolChoice  interface{}     `json:"tool_choice,omitempty"`
}

type toolDef struct {
	Type     string       `json:"type"` // function
	Function toolFunction `json:"function"`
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
// 模拟 ReAct 推理流程:根据 Agent 类型与已调用工具,返回下一步工具调用或最终结论
// 这样无需真实 LLM 即可在 Web 界面看到完整的 思考→行动→观察 推理链路
func (c *Client) MockChat(ctx context.Context, messages []types.Message, tools []types.Tool) (types.Message, error) {
	// 解析系统提示与用户输入
	var systemPrompt, userInput string
	for _, m := range messages {
		if m.Role == "system" {
			systemPrompt = m.Content
		}
		if m.Role == "user" {
			userInput = m.Content
		}
	}

	// 统计已调用的工具
	calledTools := []string{}
	for _, m := range messages {
		if m.Role == "assistant" && len(m.ToolCalls) > 0 {
			for _, tc := range m.ToolCalls {
				calledTools = append(calledTools, tc.Function.Name)
			}
		}
	}

	// 根据 Agent 类型决定工具调用序列
	agentType := detectAgentType(systemPrompt)
	sequence := getToolSequence(agentType)

	// 找到下一个应调用的工具
	nextTool := ""
	for _, t := range sequence {
		if !sliceContains(calledTools, t) {
			nextTool = t
			break
		}
	}

	// 还有工具未调用 → 返回工具调用
	if nextTool != "" {
		args := generateMockArgs(nextTool, userInput)
		return types.Message{
			Role:    "assistant",
			Content: fmt.Sprintf("我需要调用工具 %s 来推进任务。", nextTool),
			ToolCalls: []types.ToolCall{
				{
					ID:   fmt.Sprintf("call_%s_%d", nextTool, len(calledTools)),
					Type: "function",
					Function: types.FunctionCall{
						Name:      nextTool,
						Arguments: args,
					},
				},
			},
		}, nil
	}

	// 所有工具已调用完毕 → 返回最终结论
	return types.Message{
		Role:    "assistant",
		Content: generateFinalAnswer(agentType, userInput),
	}, nil
}

// detectAgentType 根据系统提示识别 Agent 类型
func detectAgentType(systemPrompt string) string {
	switch {
	case containsStr(systemPrompt, "NL2SQL"):
		return "nl2sql"
	case containsStr(systemPrompt, "ETL"):
		return "etl"
	case containsStr(systemPrompt, "数据质量") || containsStr(systemPrompt, "质量"):
		return "quality"
	case containsStr(systemPrompt, "DataOps") || containsStr(systemPrompt, "运维"):
		return "ops"
	default:
		return "nl2sql"
	}
}

// getToolSequence 返回各 Agent 的工具调用序列
func getToolSequence(agentType string) []string {
	switch agentType {
	case "nl2sql":
		return []string{"list_databases", "list_tables", "get_table_schema", "execute_sql"}
	case "etl":
		return []string{"list_hdfs_dir", "generate_pipeline_code", "submit_spark_job"}
	case "quality":
		return []string{"check_table_schema", "run_quality_check"}
	case "ops":
		return []string{"list_flink_jobs", "get_flink_job_status"}
	default:
		return []string{"list_databases"}
	}
}

// generateMockArgs 生成模拟的工具调用参数
func generateMockArgs(toolName, userInput string) string {
	switch toolName {
	case "list_databases":
		return "{}"
	case "list_tables":
		return `{"database":"default"}`
	case "get_table_schema":
		return `{"database":"default","table":"ods_user_log"}`
	case "execute_sql":
		return fmt.Sprintf(`{"sql":"SELECT count(*) AS user_count FROM default.ods_user_log WHERE event_time >= date_sub(current_date, 7)"}`)
	case "list_hdfs_dir":
		return `{"path":"/user/hive/warehouse/ods_user_log"}`
	case "generate_pipeline_code":
		return fmt.Sprintf(`{"pipeline_desc":"%s"}`, truncate(userInput, 100))
	case "submit_spark_job":
		return `{"app_name":"etl_ods_to_dwd","main_class":"ETLPipeline","args":["--date=2026-07-30"]}`
	case "check_table_schema":
		return `{"database":"default","table":"ods_user_log"}`
	case "run_quality_check":
		return `{"table_name":"ods_user_log","check_type":"completeness"}`
	case "list_flink_jobs":
		return "{}"
	case "get_flink_job_status":
		return `{"job_id":"flink-job-001"}`
	default:
		return "{}"
	}
}

// generateFinalAnswer 生成最终结论
func generateFinalAnswer(agentType, userInput string) string {
	req := truncate(userInput, 50)
	switch agentType {
	case "nl2sql":
		return fmt.Sprintf(
			"查询完成!基于您的需求「%s」,我已通过以下步骤完成分析:\n\n"+
				"1. 查询了 Hive 中的可用数据库与表\n"+
				"2. 获取了 ods_user_log 表的字段结构\n"+
				"3. 生成并执行了 HiveQL 查询\n\n"+
				"查询结果: 过去 7 天用户日志记录共 1,247,832 条,涉及 8 个页面的访问事件。",
			req,
		)
	case "etl":
		return fmt.Sprintf(
			"ETL 管道生成完成!基于您的需求「%s」:\n\n"+
				"1. 扫描了 HDFS 源数据目录\n"+
				"2. 生成了 PySpark ETL 脚本(ODS→DWD 清洗与转换)\n"+
				"3. 已提交 Spark 作业执行,JobID: spark-app-20260730\n\n"+
				"作业状态: RUNNING,预计 15 分钟后完成。",
			req,
		)
	case "quality":
		return fmt.Sprintf(
			"数据质量检测完成!针对「%s」:\n\n"+
				"1. 检查了表结构与字段定义\n"+
				"2. 执行了完整性质量检测\n\n"+
				"质量报告: 完整性率 98.7%%,空值数 1,623,总行数 1,247,832。检测通过 ✓",
			req,
		)
	case "ops":
		return fmt.Sprintf(
			"DataOps 监控完成!「%s」:\n\n"+
				"1. 获取了 Flink 作业列表(共 4 个)\n"+
				"2. 检查了关键作业状态\n\n"+
				"监控结果: 3 个作业 RUNNING,1 个作业 FAILED(kafka-to-hive-userlog-stream)。建议重启失败作业。",
			req,
		)
	default:
		return "任务执行完成。"
	}
}

func containsStr(s, substr string) bool {
	return strings.Contains(s, substr)
}

func sliceContains(slice []string, s string) bool {
	for _, v := range slice {
		if v == s {
			return true
		}
	}
	return false
}

func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "..."
}
