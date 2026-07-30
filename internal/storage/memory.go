package storage

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/dataagent/dataagent/internal/types"
	"github.com/sirupsen/logrus"
)

// MemoryStore 基于内存的任务存储,支持持久化到 JSON 文件
// 采用纯 Go 实现,无 CGO 依赖,适合 Windows 环境直接部署运行
type MemoryStore struct {
	tasks    map[string]*types.Task
	results  map[string]*types.TaskResult
	mu       sync.RWMutex
	filePath string
	log      *logrus.Entry
}

// NewMemoryStore 创建内存存储,filePath 为空则不持久化
func NewMemoryStore(filePath string) *MemoryStore {
	s := &MemoryStore{
		tasks:    make(map[string]*types.Task),
		results:  make(map[string]*types.TaskResult),
		filePath: filePath,
		log:      logrus.WithField("component", "storage"),
	}
	if filePath != "" {
		s.load()
	}
	return s
}

func (s *MemoryStore) SaveTask(task *types.Task) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tasks[task.ID] = task
	return s.persistLocked()
}

func (s *MemoryStore) GetTask(id string) (*types.Task, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	task, ok := s.tasks[id]
	if !ok {
		return nil, nil
	}
	return task, nil
}

func (s *MemoryStore) ListTasks(limit int) ([]*types.Task, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	tasks := make([]*types.Task, 0, len(s.tasks))
	for _, t := range s.tasks {
		tasks = append(tasks, t)
	}
	// 按创建时间倒序
	for i := 0; i < len(tasks); i++ {
		for j := i + 1; j < len(tasks); j++ {
			if tasks[j].CreatedAt.After(tasks[i].CreatedAt) {
				tasks[i], tasks[j] = tasks[j], tasks[i]
			}
		}
	}
	if len(tasks) > limit {
		tasks = tasks[:limit]
	}
	return tasks, nil
}

func (s *MemoryStore) SaveResult(result *types.TaskResult) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.results[result.TaskID] = result
	return s.persistLocked()
}

func (s *MemoryStore) GetResult(taskID string) (*types.TaskResult, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result, ok := s.results[taskID]
	if !ok {
		return nil, nil
	}
	return result, nil
}

// persistLocked 持久化到 JSON 文件 (调用方需已持有锁)
func (s *MemoryStore) persistLocked() error {
	if s.filePath == "" {
		return nil
	}
	dir := filepath.Dir(s.filePath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}

	data := struct {
		Tasks   map[string]*types.Task       `json:"tasks"`
		Results map[string]*types.TaskResult `json:"results"`
	}{
		Tasks:   s.tasks,
		Results: s.results,
	}

	b, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(s.filePath, b, 0644)
}

func (s *MemoryStore) load() {
	b, err := os.ReadFile(s.filePath)
	if err != nil {
		return
	}
	var data struct {
		Tasks   map[string]*types.Task       `json:"tasks"`
		Results map[string]*types.TaskResult `json:"results"`
	}
	if err := json.Unmarshal(b, &data); err != nil {
		s.log.WithError(err).Warn("加载持久化数据失败")
		return
	}
	s.tasks = data.Tasks
	s.results = data.Results
	s.log.Infof("已加载 %d 个任务记录", len(s.tasks))
}

// Cleanup 清理超过保留时长的历史数据
func (s *MemoryStore) Cleanup(retention time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cutoff := time.Now().Add(-retention)
	for id, t := range s.tasks {
		if t.CreatedAt.Before(cutoff) {
			delete(s.tasks, id)
			delete(s.results, id)
		}
	}
	_ = s.persistLocked()
}
