package spark

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/dataagent/dataagent/internal/config"
	"github.com/sirupsen/logrus"
)

// Spark 是大数据平台中处理批量与流式计算的核心执行引擎,常用于 ETL、
// 机器学习训练、图计算等场景。Spark 通过 Spark Standalone / YARN / K8s 调度
// 资源,并对外暴露 REST API 用于作业提交与状态跟踪。本 Connector 封装作业
// 提交、状态查询、取消等核心能力,对上层 Agent 屏蔽底层 REST 细节。

// Connector 定义 Spark 作业管理的统一接口
type Connector interface {
	// SubmitJob 提交 Spark 作业,返回作业 ID 与初始状态
	SubmitJob(ctx context.Context, req SubmitJobRequest) (*JobResult, error)
	// GetJobStatus 查询作业状态与进度
	GetJobStatus(ctx context.Context, jobId string) (*JobStatus, error)
	// CancelJob 取消正在运行的作业
	CancelJob(ctx context.Context, jobId string) error
}

// SubmitJobRequest 描述一次 Spark 作业提交请求
type SubmitJobRequest struct {
	AppName   string   `json:"app_name"`   // 应用名称,显示在 Spark Web UI
	MainClass string   `json:"main_class"` // 主类全限定名,例如 com.dataagent.etl.UserAgg
	Args      []string `json:"args"`       // 应用程序参数
	Files     []string `json:"files"`      // 额外依赖文件(jar/conf 等)
}

// JobResult 表示作业提交结果
type JobResult struct {
	JobID string `json:"job_id"` // 内部作业 ID
	State string `json:"state"`  // 初始状态,通常为 RUNNING / QUEUED
	AppID string `json:"app_id"` // Spark 分配的 Application ID(如 app-202401010000-0001)
}

// JobStatus 描述作业运行状态
type JobStatus struct {
	JobID    string  `json:"job_id"`
	State    string  `json:"state"`    // RUNNING / SUCCESS / FAILED / KILLED
	Progress float64 `json:"progress"` // 0.0 ~ 1.0
	Duration int64   `json:"duration"`  // 已运行时长(毫秒)
}

// 作业状态常量,对齐 Spark REST API 描述
const (
	StateQueued  = "QUEUED"
	StateRunning = "RUNNING"
	StateSuccess = "SUCCESS"
	StateFailed  = "FAILED"
	StateKilled  = "KILLED"
)

// jobEntry 内存中记录的作业状态
type jobEntry struct {
	status    JobStatus
	submitTs  time.Time
	transTs   time.Time // 进入 RUNNING 的时间戳,用于模拟状态迁移
}

// MockConnector 模拟 Spark 集群行为:提交后短暂保持 RUNNING,
// 2 秒后自动迁移为 SUCCESS,便于上层在不依赖真实集群的情况下完成演示。
type MockConnector struct {
	cfg  config.SparkConfig
	jobs map[string]*jobEntry
	log  *logrus.Entry
	mu   sync.RWMutex
}

// New 创建 Spark Connector,默认返回 Mock 实现。
// 后续可在此扩展真实 Spark REST 客户端 (http://master:6066/api/v1/submissions/*)。
func New(cfg config.SparkConfig) Connector {
	log := logrus.WithField("component", "spark")
	log.Infof("初始化 Spark Connector,master=%s webui=%s app=%s", cfg.Master, cfg.WebUI, cfg.AppName)
	return &MockConnector{
		cfg:  cfg,
		jobs: make(map[string]*jobEntry),
		log:  log,
	}
}

// SubmitJob 提交一个 Spark 作业
func (m *MockConnector) SubmitJob(ctx context.Context, req SubmitJobRequest) (*JobResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	jobID := fmt.Sprintf("spark-job-%d", time.Now().UnixNano())
	appID := fmt.Sprintf("app-%s-0001", time.Now().Format("20060102150405"))

	entry := &jobEntry{
		status: JobStatus{
			JobID:    jobID,
			State:    StateRunning,
			Progress: 0.1,
			Duration: 0,
		},
		submitTs: time.Now(),
		transTs:  time.Now(),
	}
	m.jobs[jobID] = entry

	m.log.WithFields(logrus.Fields{
		"job_id":     jobID,
		"app_name":   req.AppName,
		"main_class":  req.MainClass,
		"args":       req.Args,
	}).Info("Spark 作业已提交")

	return &JobResult{
		JobID: jobID,
		State: StateRunning,
		AppID: appID,
	}, nil
}

// GetJobStatus 查询作业状态。Mock 实现:提交后 2 秒迁移为 SUCCESS,期间线性进度增长。
func (m *MockConnector) GetJobStatus(ctx context.Context, jobId string) (*JobStatus, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.jobs[jobId]
	if !ok {
		err := fmt.Errorf("作业 %s 不存在", jobId)
		m.log.WithError(err).Warn("查询作业状态失败")
		return nil, err
	}

	elapsed := time.Since(entry.submitTs)
	entry.status.Duration = elapsed.Milliseconds()

	switch entry.status.State {
	case StateRunning:
		if elapsed >= 2*time.Second {
			entry.status.State = StateSuccess
			entry.status.Progress = 1.0
		} else {
			// 按时间线性推进进度
			entry.status.Progress = float64(elapsed) / float64(2*time.Second)
			if entry.status.Progress > 0.99 {
				entry.status.Progress = 0.99
			}
		}
	}

	m.log.WithFields(logrus.Fields{
		"job_id":   jobId,
		"state":    entry.status.State,
		"progress": fmt.Sprintf("%.2f", entry.status.Progress),
	}).Info("查询作业状态")

	status := entry.status
	return &status, nil
}

// CancelJob 取消作业。仅 RUNNING 状态的作业可被取消。
func (m *MockConnector) CancelJob(ctx context.Context, jobId string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.jobs[jobId]
	if !ok {
		err := fmt.Errorf("作业 %s 不存在", jobId)
		m.log.WithError(err).Warn("取消作业失败")
		return err
	}

	if entry.status.State != StateRunning {
		err := fmt.Errorf("作业 %s 当前状态为 %s,无法取消", jobId, entry.status.State)
		m.log.WithError(err).Warn("取消作业失败")
		return err
	}

	entry.status.State = StateKilled
	m.log.WithField("job_id", jobId).Info("作业已取消")
	return nil
}
