package flink

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/dataagent/dataagent/internal/config"
	"github.com/sirupsen/logrus"
)

// Flink 是大数据平台中处理流式计算的核心引擎,擅长低延迟、 Exactly-Once 语义的
// 实时数据处理场景,如实时数仓、实时风控、实时推荐特征计算等。Flink JobManager
// 通过 REST API (默认 8081 端口) 对外暴露作业管理能力,包括 JAR 上传、作业提交、
// Savepoint、状态查询、作业取消等。本 Connector 屏蔽底层 REST 细节,对 Agent
// 提供统一的流式作业生命周期管理接口。

// Connector 定义 Flink 作业管理的统一接口
type Connector interface {
	// SubmitJob 提交 Flink 作业,返回作业 ID 与初始状态
	SubmitJob(ctx context.Context, req SubmitJobRequest) (*JobResult, error)
	// GetJobStatus 查询作业运行状态
	GetJobStatus(ctx context.Context, jobId string) (*JobStatus, error)
	// CancelJob 取消正在运行的作业
	CancelJob(ctx context.Context, jobId string) error
	// ListJobs 列出 Flink 集群上所有作业概览
	ListJobs(ctx context.Context) ([]JobOverview, error)
}

// SubmitJobRequest 描述 Flink 作业提交请求
type SubmitJobRequest struct {
	JarID       string `json:"jar_id"`        // 已上传至 JobManager 的 JAR ID
	ProgramArgs string `json:"program_args"`  // 程序入口参数
	Parallelism int    `json:"parallelism"`   // 作业并行度,0 表示使用集群默认值
}

// JobResult 表示作业提交结果
type JobResult struct {
	JobID  string `json:"job_id"`  // Flink 返回的 32 位十六进制 JobID
	State string `json:"state"`   // 通常为 INITIALIZING / RESTARTING / RUNNING
}

// JobStatus 描述作业运行状态
type JobStatus struct {
	JobID    string  `json:"job_id"`
	State    string  `json:"state"`    // INITIALIZING / CREATED / RUNNING / FAILING / FAILED / CANCELED / FINISHED
	Progress float64 `json:"progress"` // 0.0 ~ 1.0,流式作业通常为 0 或 1
	Duration int64   `json:"duration"` // 运行时长(毫秒)
}

// JobOverview 作业概览,对应 Flink REST API /jobs/overview 返回项
type JobOverview struct {
	JID   string `json:"jid"`
	Name  string `json:"name"`
	State string `json:"state"`
}

// 作业状态常量,对齐 Flink 官方 REST API
const (
	StateInitializing = "INITIALIZING"
	StateCreated      = "CREATED"
	StateRunning      = "RUNNING"
	StateFailing       = "FAILING"
	StateFailed       = "FAILED"
	StateCanceled     = "CANCELED"
	StateFinished     = "FINISHED"
)

// jobEntry 内存中记录的作业状态
type jobEntry struct {
	overview JobOverview
	status   JobStatus
	submitTs time.Time
}

// MockConnector 模拟 Flink 集群行为,内置若干典型流式作业样例,
// 提交后短暂保持 INITIALIZING 后进入 RUNNING 状态。
type MockConnector struct {
	cfg   config.FlinkConfig
	jobs  map[string]*jobEntry
	log   *logrus.Entry
	mu    sync.RWMutex
	counter int64
}

// New 创建 Flink Connector,默认返回 Mock 实现。
// 后续可扩展真实 Flink REST 客户端 (http://jobmanager:8081/v1/jars/*)。
func New(cfg config.FlinkConfig) Connector {
	log := logrus.WithField("component", "flink")
	log.Infof("初始化 Flink Connector,jobmanager=%s parallelism=%d", cfg.JobManager, cfg.Parallelism)

	mc := &MockConnector{
		cfg:  cfg,
		jobs: make(map[string]*jobEntry),
		log:  log,
	}
	mc.seed()
	return mc
}

// seed 灌入预置流式作业样例,模拟已经运行的实时作业
func (m *MockConnector) seed() {
	now := time.Now()
	samples := []struct {
		jid   string
		name  string
		state string
	}{
		{"a1b2c3d4e5f67890123456789012345", "kafka-to-hive-userlog-stream", StateRunning},
		{"b2c3d4e5f678901234567890123456a1", "mysql-cdc-realtime-sync-orders", StateRunning},
		{"c3d4e5f6789012345678901234567a1b", "realtime-user-portrait-compute", StateRunning},
		{"d4e5f6789012345678901234567a1b2c", "realtime-risk-control-flink", StateFinished},
	}

	for _, s := range samples {
		entry := &jobEntry{
			overview: JobOverview{JID: s.jid, Name: s.name, State: s.state},
			status: JobStatus{
				JobID:    s.jid,
				State:    s.state,
				Progress: 0.0,
				Duration: int64(time.Since(now.Add(-30 * time.Minute)).Milliseconds()),
			},
			submitTs: now.Add(-30 * time.Minute),
		}
		m.jobs[s.jid] = entry
	}
}

// SubmitJob 提交 Flink 作业
func (m *MockConnector) SubmitJob(ctx context.Context, req SubmitJobRequest) (*JobResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.counter++
	// 模拟 Flink JobID: 32 位十六进制串
	jobID := fmt.Sprintf("%032x", time.Now().UnixNano())

	entry := &jobEntry{
		overview: JobOverview{
			JID:   jobID,
			Name:  fmt.Sprintf("mock-streaming-job-%d", m.counter),
			State: StateInitializing,
		},
		status: JobStatus{
			JobID:    jobID,
			State:    StateInitializing,
			Progress: 0.0,
			Duration: 0,
		},
		submitTs: time.Now(),
	}
	m.jobs[jobID] = entry

	m.log.WithFields(logrus.Fields{
		"job_id":      jobID,
		"jar_id":      req.JarID,
		"parallelism": req.Parallelism,
	}).Info("Flink 作业已提交")

	return &JobResult{
		JobID:  jobID,
		State:  StateInitializing,
	}, nil
}

// GetJobStatus 查询作业状态。Mock 实现:提交 1 秒后从 INITIALIZING 迁移到 RUNNING。
func (m *MockConnector) GetJobStatus(ctx context.Context, jobId string) (*JobStatus, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.jobs[jobId]
	if !ok {
		err := fmt.Errorf("作业 %s 不存在", jobId)
		m.log.WithError(err).Warn("查询 Flink 作业状态失败")
		return nil, err
	}

	elapsed := time.Since(entry.submitTs)
	entry.status.Duration = int64(elapsed.Milliseconds())

	// 状态迁移: INITIALIZING -> RUNNING,流式作业保持 RUNNING
	if entry.status.State == StateInitializing && elapsed >= time.Second {
		entry.status.State = StateRunning
		entry.overview.State = StateRunning
	}

	m.log.WithFields(logrus.Fields{
		"job_id": jobId,
		"state":  entry.status.State,
	}).Info("查询 Flink 作业状态")

	status := entry.status
	return &status, nil
}

// CancelJob 取消 Flink 作业
func (m *MockConnector) CancelJob(ctx context.Context, jobId string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.jobs[jobId]
	if !ok {
		err := fmt.Errorf("作业 %s 不存在", jobId)
		m.log.WithError(err).Warn("取消 Flink 作业失败")
		return err
	}

	if entry.status.State == StateFinished || entry.status.State == StateCanceled ||
		entry.status.State == StateFailed {
		err := fmt.Errorf("作业 %s 当前状态为 %s,无法取消", jobId, entry.status.State)
		m.log.WithError(err).Warn("取消 Flink 作业失败")
		return err
	}

	entry.status.State = StateCanceled
	entry.overview.State = StateCanceled
	m.log.WithField("job_id", jobId).Info("Flink 作业已取消")
	return nil
}

// ListJobs 列出所有作业概览
func (m *MockConnector) ListJobs(ctx context.Context) ([]JobOverview, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	overviews := make([]JobOverview, 0, len(m.jobs))
	for _, e := range m.jobs {
		overviews = append(overviews, e.overview)
	}
	m.log.WithField("count", len(overviews)).Info("列出 Flink 作业")
	return overviews, nil
}
