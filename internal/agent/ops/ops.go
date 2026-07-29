package ops

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/dataagent/dataagent/internal/agent"
	"github.com/dataagent/dataagent/internal/bigdata/flink"
	"github.com/dataagent/dataagent/internal/bigdata/spark"
	"github.com/dataagent/dataagent/internal/config"
	"github.com/dataagent/dataagent/internal/llm"
	"github.com/dataagent/dataagent/internal/types"
)

// OpsAgent DataOps 运维 Agent
// 核心能力: 智能化大数据平台运维,监控 Flink/Spark 作业状态,检测异常,
// 处理失败作业,保障数据产出的 SLA,并对流水线进行自动自愈
//
// 工作流程:
//   1. 调用 list_flink_jobs 列出 Flink 集群上的所有流式作业
//   2. 对异常作业调用 get_flink_job_status / get_spark_job_status 查询详细状态
//   3. 分析作业失败原因,给出恢复或重试建议
//   4. 汇总监控数据生成运维报告
type OpsAgent struct {
	*agent.BaseAgent
	flink   flink.Connector
	spark   spark.Connector
	maxIter int
}

// New 创建 DataOps Agent,注入 LLM 客户端、Flink 与 Spark 连接器
func New(llmClient *llm.Client, flinkConn flink.Connector, sparkConn spark.Connector, cfg config.OrchestratorConfig) *OpsAgent {
	a := &OpsAgent{
		BaseAgent: agent.NewBaseAgent("ops_agent", "DataOps 运维 Agent,监控 Flink/Spark 作业状态,检测异常并自动自愈数据流水线", llmClient),
		flink:     flinkConn,
		spark:     sparkConn,
		maxIter:   cfg.MaxIterations,
	}

	// 注册 Agent 可调用的工具
	// 工具 1: 列出 Flink 作业 —— 获取当前集群上所有流式作业概览
	a.RegisterTool(types.Tool{
		Name:        "list_flink_jobs",
		Description: "列出 Flink 集群上所有作业的概览,包括作业 ID、名称、运行状态",
		Parameters: map[string]interface{}{
			"type":       "object",
			"properties": map[string]interface{}{},
		},
	}, &listFlinkJobsTool{flink: flinkConn})

	// 工具 2: 查询 Flink 作业状态 —— 对异常作业进行详细状态查询
	a.RegisterTool(types.Tool{
		Name:        "get_flink_job_status",
		Description: "查询指定 Flink 作业的详细运行状态与进度。参数: job_id(Flink 作业 ID)",
		Parameters: map[string]interface{}{
			"type": "object",
			"properties": map[string]interface{}{
				"job_id": map[string]interface{}{
					"type":        "string",
					"description": "Flink 作业 ID(32 位十六进制串)",
				},
			},
			"required": []string{"job_id"},
		},
	}, &getFlinkJobStatusTool{flink: flinkConn})

	// 工具 3: 查询 Spark 作业状态 —— 监控批处理作业执行情况
	a.RegisterTool(types.Tool{
		Name:        "get_spark_job_status",
		Description: "查询指定 Spark 作业的详细运行状态与进度。参数: job_id(Spark 作业 ID)",
		Parameters: map[string]interface{}{
			"type": "object",
			"properties": map[string]interface{}{
				"job_id": map[string]interface{}{
					"type":        "string",
					"description": "Spark 作业 ID,例如 spark-job-1700000000000",
				},
			},
			"required": []string{"job_id"},
		},
	}, &getSparkJobStatusTool{spark: sparkConn})

	return a
}

func (a *OpsAgent) SystemPrompt() string {
	return `你是 DataAgent 平台的 DataOps 运维专家 Agent,职责是监控大数据作业状态、检测异常、处理失败、保障数据产出 SLA 并对流水线进行自动自愈。

工作流程:
1. 调用 list_flink_jobs 获取 Flink 集群上所有流式作业概览
2. 对状态异常(RUNNING 之外)的作业调用 get_flink_job_status 查询详细状态
3. 如涉及批处理作业,调用 get_spark_job_status 查询 Spark 作业执行情况
4. 综合分析作业健康度,识别失败作业并给出恢复建议(重启/扩容/降级)
5. 汇总监控结果生成运维报告

关注重点:
- 长时间处于 FAILING / FAILED 的作业需要立即告警
- RUNNING 但进度长期不增长的作业可能存在数据倾斜或反压
- FINISHED 状态的流式作业通常表示异常退出,需排查原因
- 批处理作业超过预期时长未完成应触发 SLA 预警

注意事项:
- 输出运维报告时需包含作业清单、状态分布、异常作业与处理建议
- 对每个异常作业给出明确的根因假设与下一步行动建议`
}

// Execute 执行 DataOps 监控任务
func (a *OpsAgent) Execute(ctx context.Context, task *types.Task) (*types.TaskResult, error) {
	result, err := a.ReActLoop(ctx, a.SystemPrompt(), task.Input, a.maxIter)
	if err != nil {
		return nil, err
	}

	// 从推理过程中收集作业状态,汇总生成运维监控报告
	jobsMonitored := 0
	runningJobs := 0
	failedJobs := 0
	jobStatuses := make([]map[string]interface{}, 0)

	for _, step := range result.Steps {
		switch step.Action {
		case "list_flink_jobs":
			// 统计 Flink 作业概览中的作业数与运行状态分布
			overview, count, running, failed := parseFlinkJobOverview(step.ToolOutput)
			jobsMonitored += count
			runningJobs += running
			failedJobs += failed
			jobStatuses = append(jobStatuses, overview...)
		case "get_flink_job_status":
			if status := parseJobStatus(step.ToolOutput, "flink"); status != nil {
				jobStatuses = append(jobStatuses, status)
				jobsMonitored++
				switch status["state"] {
				case "RUNNING":
					runningJobs++
				case "FAILED", "FAILING":
					failedJobs++
				}
			}
		case "get_spark_job_status":
			if status := parseJobStatus(step.ToolOutput, "spark"); status != nil {
				jobStatuses = append(jobStatuses, status)
				jobsMonitored++
				switch status["state"] {
				case "RUNNING":
					runningJobs++
				case "FAILED":
					failedJobs++
				}
			}
		}
	}

	// 生成运维监控报告作为产物
	report := map[string]interface{}{
		"jobs_monitored": jobsMonitored,
		"running_jobs":   runningJobs,
		"failed_jobs":    failedJobs,
		"job_details":    jobStatuses,
		"health_summary": summarizeHealth(runningJobs, failedJobs, jobsMonitored),
	}
	reportJSON, _ := json.Marshal(report)
	result.Artifacts = append(result.Artifacts, types.Artifact{
		Type:    "report",
		Name:    "ops_monitoring.json",
		Content: string(reportJSON),
	})

	result.Metrics = map[string]interface{}{
		"jobs_monitored": jobsMonitored,
		"running_jobs":   runningJobs,
		"failed_jobs":    failedJobs,
		"total_steps":    len(result.Steps),
	}

	return result, nil
}

// === 工具实现 ===

// listFlinkJobsTool 封装 Flink 作业列表查询
type listFlinkJobsTool struct {
	flink flink.Connector
}

func (t *listFlinkJobsTool) Execute(ctx context.Context, args string) (string, error) {
	jobs, err := t.flink.ListJobs(ctx)
	if err != nil {
		return "", err
	}
	b, _ := json.Marshal(jobs)
	return string(b), nil
}

// getFlinkJobStatusTool 封装 Flink 作业状态查询
type getFlinkJobStatusTool struct {
	flink flink.Connector
}

func (t *getFlinkJobStatusTool) Execute(ctx context.Context, args string) (string, error) {
	var p struct {
		JobID string `json:"job_id"`
	}
	if err := json.Unmarshal([]byte(args), &p); err != nil {
		return "", fmt.Errorf("解析参数失败: %w", err)
	}

	status, err := t.flink.GetJobStatus(ctx, p.JobID)
	if err != nil {
		return "", err
	}
	if status == nil {
		return "", fmt.Errorf("Flink 作业 %s 状态为空", p.JobID)
	}
	b, _ := json.Marshal(status)
	return string(b), nil
}

// getSparkJobStatusTool 封装 Spark 作业状态查询
type getSparkJobStatusTool struct {
	spark spark.Connector
}

func (t *getSparkJobStatusTool) Execute(ctx context.Context, args string) (string, error) {
	var p struct {
		JobID string `json:"job_id"`
	}
	if err := json.Unmarshal([]byte(args), &p); err != nil {
		return "", fmt.Errorf("解析参数失败: %w", err)
	}

	status, err := t.spark.GetJobStatus(ctx, p.JobID)
	if err != nil {
		return "", err
	}
	if status == nil {
		return "", fmt.Errorf("Spark 作业 %s 状态为空", p.JobID)
	}
	b, _ := json.Marshal(status)
	return string(b), nil
}

// parseFlinkJobOverview 解析 Flink 作业概览 JSON,返回作业详情列表及状态统计
func parseFlinkJobOverview(output string) ([]map[string]interface{}, int, int, int) {
	var jobs []flink.JobOverview
	if err := json.Unmarshal([]byte(output), &jobs); err != nil {
		return nil, 0, 0, 0
	}
	overview := make([]map[string]interface{}, 0, len(jobs))
	count, running, failed := 0, 0, 0
	for _, j := range jobs {
		entry := map[string]interface{}{
			"engine": "flink",
			"job_id": j.JID,
			"name":   j.Name,
			"state":  j.State,
		}
		overview = append(overview, entry)
		count++
		switch j.State {
		case flink.StateRunning:
			running++
		case flink.StateFailed, flink.StateFailing:
			failed++
		}
	}
	return overview, count, running, failed
}

// parseJobStatus 解析单个作业状态 JSON,附加引擎类型
func parseJobStatus(output, engine string) map[string]interface{} {
	var status map[string]interface{}
	if err := json.Unmarshal([]byte(output), &status); err != nil {
		return nil
	}
	status["engine"] = engine
	return status
}

// summarizeHealth 根据作业状态分布生成总体健康度结论
func summarizeHealth(running, failed, total int) string {
	if total == 0 {
		return "未监控到任何作业"
	}
	if failed == 0 {
		return fmt.Sprintf("全部 %d 个作业运行正常,无失败作业", total)
	}
	return fmt.Sprintf("共监控 %d 个作业,其中 %d 个运行中,%d 个失败,需立即处理", total, running, failed)
}
