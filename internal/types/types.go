package types

import "time"

// Task 表示一个由用户提交给 Agent 的任务
type Task struct {
	ID          string                 `json:"id"`
	Type        string                 `json:"type"` // nl2sql / etl / quality / ops / auto
	Input       string                 `json:"input"`
	Context     map[string]interface{} `json:"context,omitempty"`
	Status      TaskStatus             `json:"status"`
	CreatedAt   time.Time              `json:"created_at"`
	UpdatedAt   time.Time              `json:"updated_at"`
	CompletedAt *time.Time             `json:"completed_at,omitempty"`
}

type TaskStatus string

const (
	TaskStatusPending   TaskStatus = "pending"
	TaskStatusRunning   TaskStatus = "running"
	TaskStatusSucceeded TaskStatus = "succeeded"
	TaskStatusFailed    TaskStatus = "failed"
)

// TaskResult Agent 任务执行结果
type TaskResult struct {
	TaskID    string                 `json:"task_id"`
	AgentName string                 `json:"agent_name"`
	Output    string                 `json:"output"`
	Artifacts []Artifact             `json:"artifacts,omitempty"`
	Metrics   map[string]interface{} `json:"metrics,omitempty"`
	Steps     []StepTrace            `json:"steps"`
}

// Artifact 任务产物(生成的 SQL、ETL 脚本、报告等)
type Artifact struct {
	Type     string `json:"type"` // sql / script / report / chart
	Name     string `json:"name"`
	Content  string `json:"content"`
	Language string `json:"language,omitempty"`
}

// StepTrace 单步推理轨迹,用于可观测与审计
type StepTrace struct {
	Step       int       `json:"step"`
	Thought    string    `json:"thought"`    // Agent 思考
	Action     string    `json:"action"`     // 执行动作(工具调用)
	ToolInput  string    `json:"tool_input"` // 工具入参
	ToolOutput string    `json:"tool_output"`
	Timestamp  time.Time `json:"timestamp"`
	DurationMs int64     `json:"duration_ms"`
}

// Message LLM 对话消息
type Message struct {
	Role       string     `json:"role"` // system / user / assistant / tool
	Content    string     `json:"content"`
	ToolCalls  []ToolCall `json:"tool_calls,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
}

// ToolCall 函数调用
type ToolCall struct {
	ID       string       `json:"id"`
	Type     string       `json:"type"`
	Function FunctionCall `json:"function"`
}

type FunctionCall struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

// Tool Agent 可调用的工具定义
type Tool struct {
	Name        string                 `json:"name"`
	Description string                 `json:"description"`
	Parameters  map[string]interface{} `json:"parameters"`
}

// TableSchema 数据表 schema 元信息
type TableSchema struct {
	Database string      `json:"database"`
	Table    string      `json:"table"`
	Columns  []ColumnDef `json:"columns"`
	Comment  string      `json:"comment,omitempty"`
}

type ColumnDef struct {
	Name    string `json:"name"`
	Type    string `json:"type"`
	Comment string `json:"comment,omitempty"`
}
