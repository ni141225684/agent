package etl

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/dataagent/dataagent/internal/agent"
	"github.com/dataagent/dataagent/internal/bigdata/hdfs"
	"github.com/dataagent/dataagent/internal/bigdata/spark"
	"github.com/dataagent/dataagent/internal/config"
	"github.com/dataagent/dataagent/internal/llm"
	"github.com/dataagent/dataagent/internal/types"
)

// ETLAgent ETL 流水线 Agent
// 核心能力: 根据自然语言需求自动生成 Spark/PySpark ETL 流水线脚本并提交执行
// 这是数据中台建设的核心场景: 将 ODS 原始数据加工为 DWD 明细层与 ADS 应用层数据
//
// 工作流程:
//   1. 理解用户对数据处理需求的自然语言描述
//   2. 调用 generate_pipeline_code 生成 Spark SQL + PySpark 流水线代码
//   3. 通过 list_hdfs_dir 检查输入/输出数据是否就绪
//   4. 调用 submit_spark_job 将生成的作业提交至 Spark 集群执行
type ETLAgent struct {
	*agent.BaseAgent
	spark   spark.Connector
	hdfs    hdfs.Connector
	maxIter int
}

// New 创建 ETL Agent,注入 LLM 客户端、Spark 与 HDFS 连接器
func New(llmClient *llm.Client, sparkConn spark.Connector, hdfsConn hdfs.Connector, cfg config.OrchestratorConfig) *ETLAgent {
	a := &ETLAgent{
		BaseAgent: agent.NewBaseAgent("etl_agent", "ETL流水线 Agent,根据自然语言需求生成 Spark/PySpark 数据加工脚本并提交执行", llmClient),
		spark:     sparkConn,
		hdfs:      hdfsConn,
		maxIter:   cfg.MaxIterations,
	}

	// 注册 Agent 可调用的工具
	// 工具 1: 生成 ETL 流水线代码 —— 根据数据加工需求描述生成 Spark 作业脚本骨架
	a.RegisterTool(types.Tool{
		Name:        "generate_pipeline_code",
		Description: "根据自然语言描述的 ETL 需求生成 Spark SQL + PySpark 流水线脚本骨架。参数: pipeline_desc(ETL 需求描述,例如:将 ods_user_log 清洗为 DWD 层用户行为明细)",
		Parameters: map[string]interface{}{
			"type": "object",
			"properties": map[string]interface{}{
				"pipeline_desc": map[string]interface{}{
					"type":        "string",
					"description": "ETL 流水线需求描述,包括源表、目标表、加工逻辑等",
				},
			},
			"required": []string{"pipeline_desc"},
		},
	}, &generatePipelineTool{})

	// 工具 2: 提交 Spark 作业 —— 将生成好的作业脚本提交至 Spark 集群执行
	a.RegisterTool(types.Tool{
		Name:        "submit_spark_job",
		Description: "提交 Spark 作业至集群执行,返回作业 ID。参数: app_name(应用名称), main_class(主类全限定名), args(应用程序参数数组)",
		Parameters: map[string]interface{}{
			"type": "object",
			"properties": map[string]interface{}{
				"app_name": map[string]interface{}{
					"type":        "string",
					"description": "Spark 应用名称,显示在 Web UI",
				},
				"main_class": map[string]interface{}{
					"type":        "string",
					"description": "主类全限定名,例如 com.dataagent.etl.UserAgg",
				},
				"args": map[string]interface{}{
					"type":        "array",
					"items":       map[string]interface{}{"type": "string"},
					"description": "应用程序参数列表",
				},
			},
			"required": []string{"app_name", "main_class"},
		},
	}, &submitSparkJobTool{spark: sparkConn})

	// 工具 3: 列出 HDFS 目录 —— 检查输入数据是否就绪、输出路径是否存在
	a.RegisterTool(types.Tool{
		Name:        "list_hdfs_dir",
		Description: "列出 HDFS 指定目录下的文件与子目录,用于检查数据是否就绪。参数: path(HDFS 路径,例如 /user/hive/warehouse/ods_user_log)",
		Parameters: map[string]interface{}{
			"type": "object",
			"properties": map[string]interface{}{
				"path": map[string]interface{}{
					"type":        "string",
					"description": "HDFS 目录路径",
				},
			},
			"required": []string{"path"},
		},
	}, &listHDFSDirTool{hdfs: hdfsConn})

	return a
}

func (a *ETLAgent) SystemPrompt() string {
	return `你是 DataAgent 平台的 ETL 流水线专家 Agent,职责是根据自然语言需求生成可在 Spark 上执行的 ETL 流水线脚本。

工作流程:
1. 理解用户的数据加工需求,明确源表(通常为 ODS 层)与目标表(DWD/DWS/ADS 层)
2. 调用 list_hdfs_dir 确认输入数据路径存在且文件就绪
3. 调用 generate_pipeline_code 生成 Spark SQL + PySpark 流水线代码
4. 调用 submit_spark_job 将生成作业提交至 Spark 集群执行
5. 向用户反馈作业 ID 与执行情况

数据分层规范:
- ODS: 原始数据层,与源系统结构保持一致
- DWD: 明细数据层,经过清洗与维度退化
- DWS: 汇总数据层,按主题轻度聚合
- ADS: 应用数据层,面向业务直接消费

注意事项:
- 生成的代码应包含分区写入、数据去重、空值处理等最佳实践
- SQL 中应使用分区裁剪以提升性能
- 作业参数应考虑资源合理分配`
}

// Execute 执行 ETL 任务
func (a *ETLAgent) Execute(ctx context.Context, task *types.Task) (*types.TaskResult, error) {
	result, err := a.ReActLoop(ctx, a.SystemPrompt(), task.Input, a.maxIter)
	if err != nil {
		return nil, err
	}

	// 从推理过程中提取生成的 ETL 流水线代码作为产物
	pipelineGenerated := false
	sparkJobSubmitted := false
	for i := len(result.Steps) - 1; i >= 0; i-- {
		step := result.Steps[i]
		if step.Action == "generate_pipeline_code" && !pipelineGenerated {
			// 将工具返回的代码作为 Python 脚本产物
			result.Artifacts = append(result.Artifacts, types.Artifact{
				Type:     "script",
				Name:     "etl_pipeline.py",
				Content:  extractPipelineCode(step.ToolOutput),
				Language: "python",
			})
			pipelineGenerated = true
		}
		if step.Action == "submit_spark_job" {
			sparkJobSubmitted = true
		}
	}

	result.Metrics = map[string]interface{}{
		"pipeline_generated":  pipelineGenerated,
		"spark_job_submitted": sparkJobSubmitted,
		"total_steps":         len(result.Steps),
	}

	return result, nil
}

// === 工具实现 ===

// generatePipelineTool 根据自然语言需求生成 ETL 流水线脚本骨架
type generatePipelineTool struct{}

func (t *generatePipelineTool) Execute(ctx context.Context, args string) (string, error) {
	var p struct {
		PipelineDesc string `json:"pipeline_desc"`
	}
	if err := json.Unmarshal([]byte(args), &p); err != nil {
		return "", fmt.Errorf("解析参数失败: %w", err)
	}

	// 基于需求描述生成 Spark SQL + PySpark 流水线脚本骨架
	desc := p.PipelineDesc
	if desc == "" {
		desc = "未提供具体 ETL 需求描述"
	}
	code := generateSparkPipelineSkeleton(desc)
	return code, nil
}

// generateSparkPipelineSkeleton 根据描述生成 Spark 作业脚本骨架
func generateSparkPipelineSkeleton(desc string) string {
	var sb strings.Builder
	sb.WriteString("# -*- coding: utf-8 -*-\n")
	sb.WriteString("\"\"\"Auto-generated ETL pipeline by DataAgent.\n")
	sb.WriteString("需求描述: " + desc + "\n")
	sb.WriteString("\"\"\"\n\n")
	sb.WriteString("from pyspark.sql import SparkSession\n")
	sb.WriteString("from pyspark.sql import functions as F\n\n")
	sb.WriteString("# 初始化 SparkSession\n")
	sb.WriteString("spark = SparkSession.builder \\\n")
	sb.WriteString("    .appName(\"dataagent-etl-pipeline\") \\\n")
	sb.WriteString("    .enableHiveSupport() \\\n")
	sb.WriteString("    .getOrCreate()\n\n")
	sb.WriteString("# ===== 数据分层加工: ODS -> DWD -> DWS -> ADS =====\n\n")
	sb.WriteString("# 1. 读取 ODS 原始层数据\n")
	sb.WriteString("# ods_df = spark.sql(\"SELECT * FROM ods.ods_user_log WHERE dt = '${run_date}'\")\n\n")
	sb.WriteString("# 2. 数据清洗与维度退化写入 DWD 明细层\n")
	sb.WriteString("# dwd_df = ods_df.filter(F.col(\"user_id\").isNotNull()) \\\n")
	sb.WriteString("#     .dropDuplicates([\"user_id\", \"event_time\"])\n")
	sb.WriteString("# dwd_df.write.mode(\"overwrite\").partitionBy(\"dt\").saveAsTable(\"dwd.dwd_user_action\")\n\n")
	sb.WriteString("# 3. 主题轻度聚合写入 DWS 汇总层\n")
	sb.WriteString("# dws_df = dwd_df.groupBy(\"user_id\", \"dt\").agg(\n")
	sb.WriteString("#     F.count(\"*\").alias(\"action_cnt\"),\n")
	sb.WriteString("#     F.collect_set(\"event_type\").alias(\"event_types\"))\n")
	sb.WriteString("# dws_df.write.mode(\"overwrite\").partitionBy(\"dt\").saveAsTable(\"dws.dws_user_action_daily\")\n\n")
	sb.WriteString("# 4. 业务指标计算写入 ADS 应用层\n")
	sb.WriteString("# ads_df = spark.sql(\"\"\"\n")
	sb.WriteString("#     SELECT dt, count(DISTINCT user_id) AS dau FROM dwd.dwd_user_action GROUP BY dt\n")
	sb.WriteString("# \"\"\")\n")
	sb.WriteString("# ads_df.write.mode(\"overwrite\").saveAsTable(\"ads.ads_user_dau\")\n\n")
	sb.WriteString("spark.stop()\n")
	return sb.String()
}

// submitSparkJobTool 封装 Spark 作业提交
type submitSparkJobTool struct {
	spark spark.Connector
}

func (t *submitSparkJobTool) Execute(ctx context.Context, args string) (string, error) {
	var p struct {
		AppName   string   `json:"app_name"`
		MainClass string   `json:"main_class"`
		Args      []string `json:"args"`
	}
	if err := json.Unmarshal([]byte(args), &p); err != nil {
		return "", fmt.Errorf("解析参数失败: %w", err)
	}

	job, err := t.spark.SubmitJob(ctx, spark.SubmitJobRequest{
		AppName:   p.AppName,
		MainClass: p.MainClass,
		Args:      p.Args,
	})
	if err != nil {
		return "", err
	}
	if job == nil {
		return "", fmt.Errorf("Spark 作业提交返回空结果")
	}

	b, _ := json.Marshal(job)
	return string(b), nil
}

// listHDFSDirTool 封装 HDFS 目录列表
type listHDFSDirTool struct {
	hdfs hdfs.Connector
}

func (t *listHDFSDirTool) Execute(ctx context.Context, args string) (string, error) {
	var p struct {
		Path string `json:"path"`
	}
	if err := json.Unmarshal([]byte(args), &p); err != nil {
		return "", fmt.Errorf("解析参数失败: %w", err)
	}

	infos, err := t.hdfs.ListDir(ctx, p.Path)
	if err != nil {
		return "", err
	}
	b, _ := json.Marshal(infos)
	return string(b), nil
}

// extractPipelineCode 从工具返回结果中提取流水线代码
// 工具直接返回脚本字符串,若返回为 JSON 形式则尝试取原始内容
func extractPipelineCode(toolOutput string) string {
	return toolOutput
}
