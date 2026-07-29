package agent

import (
	"context"
	"testing"
	"time"

	"github.com/dataagent/dataagent/internal/config"
	"github.com/dataagent/dataagent/internal/storage"
	"github.com/dataagent/dataagent/internal/types"
)

// mockAgent 测试用模拟 Agent
type mockAgent struct {
	name string
}

func (m *mockAgent) Name() string        { return m.name }
func (m *mockAgent) Description() string { return "测试 Agent" }
func (m *mockAgent) Tools() []types.Tool { return nil }
func (m *mockAgent) SystemPrompt() string {
	return "你是测试 Agent"
}
func (m *mockAgent) Execute(ctx context.Context, task *types.Task) (*types.TaskResult, error) {
	return &types.TaskResult{
		AgentName: m.name,
		Output:    "测试执行完成",
		Steps: []types.StepTrace{
			{Step: 1, Thought: "分析任务", Timestamp: time.Now()},
		},
	}, nil
}

// TestOrchestrator_RouteTask 测试任务路由逻辑
func TestOrchestrator_RouteTask(t *testing.T) {
	store := storage.NewMemoryStore("")
	cfg := config.OrchestratorConfig{
		MaxIterations: 5,
		MaxConcurrent: 4,
		Timeout:       30,
	}
	orch := NewOrchestrator(cfg, store)

	cases := []struct {
		input  string
		expect string
	}{
		{"nl2sql", "nl2sql_agent"},
		{"sql", "nl2sql_agent"},
		{"etl", "etl_agent"},
		{"pipeline", "etl_agent"},
		{"quality", "quality_agent"},
		{"dq", "quality_agent"},
		{"ops", "ops_agent"},
		{"monitor", "ops_agent"},
		{"auto", "nl2sql_agent"},
	}

	for _, c := range cases {
		got := orch.routeTask(c.input)
		if got != c.expect {
			t.Errorf("routeTask(%q) = %q, want %q", c.input, got, c.expect)
		}
	}
}

// TestOrchestrator_ListAgents 测试 Agent 列表
func TestOrchestrator_ListAgents(t *testing.T) {
	store := storage.NewMemoryStore("")
	cfg := config.OrchestratorConfig{MaxIterations: 5, Timeout: 30}
	orch := NewOrchestrator(cfg, store)

	orch.RegisterAgent(&mockAgent{name: "nl2sql_agent"})

	agents := orch.ListAgents()
	if len(agents) != 1 {
		t.Fatalf("期望 1 个 Agent, got %d", len(agents))
	}
	if agents[0].Name != "nl2sql_agent" {
		t.Errorf("Agent 名称不匹配: got %s", agents[0].Name)
	}
}

// TestOrchestrator_TaskExecution 测试完整任务执行流程
func TestOrchestrator_TaskExecution(t *testing.T) {
	store := storage.NewMemoryStore("")
	cfg := config.OrchestratorConfig{
		MaxIterations: 3,
		MaxConcurrent: 2,
		Timeout:       30,
	}
	orch := NewOrchestrator(cfg, store)
	orch.RegisterAgent(&mockAgent{name: "nl2sql_agent"})

	result, err := orch.SubmitTask(context.Background(), "nl2sql", "查询用户总数", nil)
	if err != nil {
		t.Fatalf("任务执行失败: %v", err)
	}
	if result == nil {
		t.Fatal("期望非空结果")
	}
	if result.AgentName != "nl2sql_agent" {
		t.Errorf("Agent 名称不匹配: got %s", result.AgentName)
	}

	// 验证任务已存储
	task, _ := orch.GetTask(result.TaskID)
	if task == nil {
		t.Fatal("任务未持久化")
	}
	if task.Status != types.TaskStatusSucceeded {
		t.Errorf("任务状态不匹配: got %s, want succeeded", task.Status)
	}
}
