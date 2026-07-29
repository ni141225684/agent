package storage

import (
	"testing"
	"time"

	"github.com/dataagent/dataagent/internal/types"
	"github.com/google/uuid"
)

// TestMemoryStore_TaskCRUD 测试任务的增删查
func TestMemoryStore_TaskCRUD(t *testing.T) {
	store := NewMemoryStore("") // 纯内存模式,不持久化

	task := &types.Task{
		ID:        uuid.NewString(),
		Type:      "nl2sql",
		Input:     "查询用户总数",
		Status:    types.TaskStatusPending,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}

	// 保存
	if err := store.SaveTask(task); err != nil {
		t.Fatalf("SaveTask 失败: %v", err)
	}

	// 查询
	got, err := store.GetTask(task.ID)
	if err != nil {
		t.Fatalf("GetTask 失败: %v", err)
	}
	if got == nil || got.ID != task.ID {
		t.Fatal("任务查询结果不匹配")
	}

	// 列表
	tasks, err := store.ListTasks(10)
	if err != nil {
		t.Fatalf("ListTasks 失败: %v", err)
	}
	if len(tasks) != 1 {
		t.Errorf("期望 1 个任务, got %d", len(tasks))
	}
}

// TestMemoryStore_ResultSave 测试结果存储
func TestMemoryStore_ResultSave(t *testing.T) {
	store := NewMemoryStore("")

	result := &types.TaskResult{
		TaskID:    "test-task-id",
		AgentName: "nl2sql_agent",
		Output:    "查询结果: 1000",
	}

	if err := store.SaveResult(result); err != nil {
		t.Fatalf("SaveResult 失败: %v", err)
	}

	got, err := store.GetResult("test-task-id")
	if err != nil {
		t.Fatalf("GetResult 失败: %v", err)
	}
	if got == nil || got.Output != result.Output {
		t.Fatal("结果查询不匹配")
	}
}

// TestMemoryStore_Persist 测试 JSON 持久化
func TestMemoryStore_Persist(t *testing.T) {
	path := "data/test_persist.json"
	store := NewMemoryStore(path)

	task := &types.Task{
		ID:        uuid.NewString(),
		Type:      "etl",
		Input:     "生成ETL管道",
		Status:    types.TaskStatusSucceeded,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}
	_ = store.SaveTask(task)

	// 重新加载,验证数据持久化
	store2 := NewMemoryStore(path)
	got, _ := store2.GetTask(task.ID)
	if got == nil {
		t.Fatal("持久化后任务丢失")
	}
}
