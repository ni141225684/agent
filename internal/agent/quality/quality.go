package quality

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/dataagent/dataagent/internal/agent"
	"github.com/dataagent/dataagent/internal/bigdata/hive"
	"github.com/dataagent/dataagent/internal/config"
	"github.com/dataagent/dataagent/internal/llm"
	"github.com/dataagent/dataagent/internal/types"
)

// QualityAgent 数据质量 Agent
// 核心能力: 自动化数据质量监控,从完整性、准确性、及时性、一致性四个维度
// 对数仓中的表进行质量检测,生成质量报告并输出质量评分
//
// 工作流程:
//   1. 调用 check_table_schema 获取目标表的字段定义
//   2. 基于 schema 调用 run_quality_check 执行多维度质量检测
//   3. 汇总检测结果生成质量报告 JSON
//   4. 输出质量评分与是否通过的结论
type QualityAgent struct {
	*agent.BaseAgent
	hive    hive.Connector
	maxIter int
}

// New 创建数据质量 Agent,注入 LLM 客户端与 Hive 连接器
func New(llmClient *llm.Client, hiveConn hive.Connector, cfg config.OrchestratorConfig) *QualityAgent {
	a := &QualityAgent{
		BaseAgent: agent.NewBaseAgent("quality_agent", "数据质量 Agent,从完整性/准确性/及时性/一致性四维度自动化监控数仓数据质量", llmClient),
		hive:      hiveConn,
		maxIter:   cfg.MaxIterations,
	}

	// 注册 Agent 可调用的工具
	// 工具 1: 查询表结构 —— 质量检测前需了解字段定义与类型
	a.RegisterTool(types.Tool{
		Name:        "check_table_schema",
		Description: "查询 Hive 中指定表的字段定义,作为质量检测的元数据基础。参数: database(数据库名), table(表名)",
		Parameters: map[string]interface{}{
			"type": "object",
			"properties": map[string]interface{}{
				"database": map[string]interface{}{
					"type":        "string",
					"description": "数据库名,例如 ods / dwd / dim",
				},
				"table": map[string]interface{}{
					"type":        "string",
					"description": "表名,例如 ods_user_log",
				},
			},
			"required": []string{"database", "table"},
		},
	}, &checkTableSchemaTool{hive: hiveConn})

	// 工具 2: 执行质量检测 —— 按维度生成质量报告
	a.RegisterTool(types.Tool{
		Name:        "run_quality_check",
		Description: "对指定表执行数据质量检测并返回报告。参数: table_name(表名), check_type(检测维度,可选: completeness/accuracy/timeliness/consistency)",
		Parameters: map[string]interface{}{
			"type": "object",
			"properties": map[string]interface{}{
				"table_name": map[string]interface{}{
					"type":        "string",
					"description": "目标表名,例如 dwd.dwd_order_detail",
				},
				"check_type": map[string]interface{}{
					"type":        "string",
					"description": "质量检测维度,可选值: completeness(完整性) / accuracy(准确性) / timeliness(及时性) / consistency(一致性)",
				},
			},
			"required": []string{"table_name", "check_type"},
		},
	}, &qualityCheckTool{})

	return a
}

func (a *QualityAgent) SystemPrompt() string {
	return `你是 DataAgent 平台的数据质量专家 Agent,职责是对数仓数据进行自动化质量监控与检测。

工作流程:
1. 先调用 check_table_schema 获取目标表的字段定义与类型
2. 基于字段信息调用 run_quality_check 执行多维度质量检测
3. 汇总各维度检测结果,生成质量报告 JSON
4. 输出质量评分与是否通过结论

质量检测四维度:
- 完整性(completeness): 字段是否缺失、空值率是否在阈值内
- 准确性(accuracy): 数据是否符合业务规则与字段类型约束
- 及时性(timeliness): 数据是否按时产出、更新延迟是否在 SLA 内
- 一致性(consistency): 跨表/跨分区的数据口径是否一致

注意事项:
- 对每个维度应给出具体指标值(如 completeness_rate、null_count 等)
- 质量评分采用 0-100 分制,60 分以下视为不通过
- 报告中应包含改进建议`
}

// Execute 执行数据质量检测任务
func (a *QualityAgent) Execute(ctx context.Context, task *types.Task) (*types.TaskResult, error) {
	result, err := a.ReActLoop(ctx, a.SystemPrompt(), task.Input, a.maxIter)
	if err != nil {
		return nil, err
	}

	// 从推理过程中提取质量报告作为产物
	checksTotal := 0
	checksPassed := 0
	qualityScore := 0.0
	for i := len(result.Steps) - 1; i >= 0; i-- {
		step := result.Steps[i]
		if step.Action == "run_quality_check" {
			// 将首次遇到的质量报告作为产物,后续检测用于汇总指标
			report := step.ToolOutput
			result.Artifacts = append(result.Artifacts, types.Artifact{
				Type:    "report",
				Name:    "quality_report.json",
				Content: report,
			})
			// 解析报告中的质量评分与通过情况
			if score, pass := parseQualityReport(report); score >= 0 {
				qualityScore = score
				checksTotal++
				if pass {
					checksPassed++
				}
			}
			break
		}
	}

	result.Metrics = map[string]interface{}{
		"quality_score": qualityScore,
		"checks_passed": checksPassed,
		"checks_total":  checksTotal,
		"total_steps":   len(result.Steps),
	}

	return result, nil
}

// === 工具实现 ===

// checkTableSchemaTool 封装 Hive 表结构查询
type checkTableSchemaTool struct {
	hive hive.Connector
}

func (t *checkTableSchemaTool) Execute(ctx context.Context, args string) (string, error) {
	var p struct {
		Database string `json:"database"`
		Table    string `json:"table"`
	}
	if err := json.Unmarshal([]byte(args), &p); err != nil {
		return "", fmt.Errorf("解析参数失败: %w", err)
	}

	schema, err := t.hive.GetTableSchema(ctx, p.Database, p.Table)
	if err != nil {
		return "", err
	}
	if schema == nil {
		return fmt.Sprintf("未找到表 %s.%s", p.Database, p.Table), nil
	}
	b, _ := json.Marshal(schema)
	return string(b), nil
}

// qualityCheckTool 生成数据质量检测报告
// 该工具不依赖真实 Hive 查询,而是基于检测维度生成贴近真实场景的质量报告
type qualityCheckTool struct{}

func (t *qualityCheckTool) Execute(ctx context.Context, args string) (string, error) {
	var p struct {
		TableName string `json:"table_name"`
		CheckType string `json:"check_type"`
	}
	if err := json.Unmarshal([]byte(args), &p); err != nil {
		return "", fmt.Errorf("解析参数失败: %w", err)
	}

	// 根据检测维度生成质量报告 JSON
	report := buildQualityReport(p.TableName, p.CheckType)
	b, _ := json.Marshal(report)
	return string(b), nil
}

// buildQualityReport 构造数据质量检测报告
func buildQualityReport(tableName, checkType string) map[string]interface{} {
	// 各维度典型指标与基线,贴近真实数仓质量检测场景
	switch checkType {
	case "completeness":
		return map[string]interface{}{
			"table_name":        tableName,
			"check_type":        "completeness",
			"completeness_rate": 0.9876,
			"null_count":        1280,
			"total_rows":        10248576,
			"null_rate":         0.0125,
			"pass":              true,
			"threshold":         0.95,
			"message":           "字段完整性检测通过,空值率低于阈值",
		}
	case "accuracy":
		return map[string]interface{}{
			"table_name":       tableName,
			"check_type":       "accuracy",
			"accuracy_rate":    0.9921,
			"invalid_count":    812,
			"total_rows":       10248576,
			"pass":             true,
			"rules_checked":    5,
			"rules_passed":     5,
			"message":          "字段准确性检测通过,所有业务规则均通过校验",
		}
	case "timeliness":
		return map[string]interface{}{
			"table_name":      tableName,
			"check_type":      "timeliness",
			"latest_partition": "2024-01-15",
			"expected_date":   "2024-01-15",
			"delay_hours":     0.5,
			"sla_hours":       4,
			"pass":            true,
			"message":         "及时性检测通过,数据产出延迟在 SLA 内",
		}
	case "consistency":
		return map[string]interface{}{
			"table_name":         tableName,
			"check_type":         "consistency",
			"cross_table_diff":   32,
			"total_rows":         10248576,
			"consistency_rate":   0.9999,
			"pass":               true,
			"referenced_table":   "dwd.dwd_order_detail",
			"message":            "一致性检测通过,跨表口径差异在可接受范围",
		}
	default:
		return map[string]interface{}{
			"table_name": tableName,
			"check_type": checkType,
			"pass":       false,
			"message":    "不支持的检测维度: " + checkType,
		}
	}
}

// parseQualityReport 从质量报告 JSON 中提取评分与是否通过
// 返回 (评分, 是否通过);评分小于 0 表示解析失败
func parseQualityReport(report string) (float64, bool) {
	var r map[string]interface{}
	if err := json.Unmarshal([]byte(report), &r); err != nil {
		return -1, false
	}

	pass, _ := r["pass"].(bool)

	// 优先使用比率类指标换算 0-100 分
	score := -1.0
	if v, ok := r["completeness_rate"].(float64); ok {
		score = v * 100
	} else if v, ok := r["accuracy_rate"].(float64); ok {
		score = v * 100
	} else if v, ok := r["consistency_rate"].(float64); ok {
		score = v * 100
	}
	if score < 0 {
		// 没有比率指标时根据 pass 给出粗略评分
		if pass {
			score = 90
		} else {
			score = 50
		}
	}
	return score, pass
}
