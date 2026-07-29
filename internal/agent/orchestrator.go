package agent

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/dataagent/dataagent/internal/config"
	"github.com/dataagent/dataagent/internal/types"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
)

// Orchestrator Agent 编排器
// 负责任务路由、Agent 调度、并发控制与生命周期管理
// 这是数据驱动落地理念的核心: 将用户自然语言意图自动分发到专业 Agent 执行
type Orchestrator struct {
	agents       map[string]Agent
	storage      TaskStore
	cfg          config.OrchestratorConfig
	log          *logrus.Entry
	mu           sync.RWMutex
}

// TaskStore 任务持久化接口
type TaskStore interface {
	SaveTask(task *types.Task) error
	GetTask(id string) (*types.Task, error)
	ListTasks(limit int) ([]*types.Task, error)
	SaveResult(result *types.TaskResult) error
	GetResult(taskID string) (*types.TaskResult, error)
}

// NewOrchestrator 创建编排器
func NewOrchestrator(cfg config.OrchestratorConfig, store TaskStore) *Orchestrator {
	return &Orchestrator{
		agents:  make(map[string]Agent),
		storage: store,
		cfg:     cfg,
		log:     logrus.WithField("component", "orchestrator"),
	}
}

// RegisterAgent 注册专业 Agent
func (o *Orchestrator) RegisterAgent(a Agent) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.agents[a.Name()] = a
	o.log.Infof("已注册 Agent: %s - %s", a.Name(), a.Description())
}

// ListAgents 列出所有已注册 Agent
func (o *Orchestrator) ListAgents() []AgentInfo {
	o.mu.RLock()
	defer o.mu.RUnlock()
	infos := make([]AgentInfo, 0, len(o.agents))
	for _, a := range o.agents {
		infos = append(infos, AgentInfo{
			Name:        a.Name(),
			Description: a.Description(),
			Tools:       len(a.Tools()),
		})
	}
	return infos
}

type AgentInfo struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	Tools       int    `json:"tools"`
}

// SubmitTask 提交任务并同步执行
func (o *Orchestrator) SubmitTask(ctx context.Context, taskType, input string, contextMap map[string]interface{}) (*types.TaskResult, error) {
	task := &types.Task{
		ID:        uuid.NewString(),
		Type:      taskType,
		Input:     input,
		Context:   contextMap,
		Status:    types.TaskStatusPending,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}

	// 选择目标 Agent
	agentName := o.routeTask(taskType)
	agent, ok := o.agents[agentName]
	if !ok {
		task.Status = types.TaskStatusFailed
		_ = o.storage.SaveTask(task)
		return nil, fmt.Errorf("未找到匹配的 Agent: %s", agentName)
	}

	task.Status = types.TaskStatusRunning
	task.UpdatedAt = time.Now()
	if err := o.storage.SaveTask(task); err != nil {
		o.log.WithError(err).Warn("保存任务失败")
	}

	o.log.WithFields(logrus.Fields{
		"task_id": task.ID,
		"type":    taskType,
		"agent":   agentName,
	}).Info("开始执行任务")

	// 设置超时上下文
	execCtx, cancel := context.WithTimeout(ctx, time.Duration(o.cfg.Timeout)*time.Second)
	defer cancel()

	result, err := agent.Execute(execCtx, task)
	if err != nil {
		task.Status = types.TaskStatusFailed
		task.UpdatedAt = time.Now()
		now := time.Now()
		task.CompletedAt = &now
		_ = o.storage.SaveTask(task)
		o.log.WithError(err).WithField("task_id", task.ID).Error("任务执行失败")
		return nil, fmt.Errorf("任务执行失败: %w", err)
	}

	result.TaskID = task.ID
	task.Status = types.TaskStatusSucceeded
	task.UpdatedAt = time.Now()
	now := time.Now()
	task.CompletedAt = &now
	_ = o.storage.SaveTask(task)
	_ = o.storage.SaveResult(result)

	o.log.WithField("task_id", task.ID).Info("任务执行完成")
	return result, nil
}

// routeTask 任务路由: 根据任务类型选择 Agent
func (o *Orchestrator) routeTask(taskType string) string {
	switch taskType {
	case "nl2sql", "sql":
		return "nl2sql_agent"
	case "etl", "pipeline":
		return "etl_agent"
	case "quality", "dq":
		return "quality_agent"
	case "ops", "monitor":
		return "ops_agent"
	case "auto", "":
		return "nl2sql_agent" // 默认走 NL2SQL Agent
	default:
		return taskType
	}
}

// GetTask 查询任务
func (o *Orchestrator) GetTask(id string) (*types.Task, error) {
	return o.storage.GetTask(id)
}

// GetResult 查询任务结果
func (o *Orchestrator) GetResult(taskID string) (*types.TaskResult, error) {
	return o.storage.GetResult(taskID)
}

// ListTasks 列出最近任务
func (o *Orchestrator) ListTasks(limit int) ([]*types.Task, error) {
	if limit <= 0 {
		limit = 20
	}
	return o.storage.ListTasks(limit)
}
