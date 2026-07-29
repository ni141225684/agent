package nl2sql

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

// NL2SQLAgent 自然语言转 SQL Agent
// 核心能力: 将业务人员的自然语言查询需求自动转化为可执行的 HiveQL/Spark SQL
// 这是 AI 赋能数据驱动落地的典型场景: 降低数据使用门槛,让非技术人员也能自助分析数据
//
// 工作流程:
//   1. 解析用户自然语言意图
//   2. 调用 Hive 元数据工具获取可用表结构
//   3. 基于 schema 生成符合语法的 SQL
//   4. 执行 SQL 并返回结果
type NL2SQLAgent struct {
	*agent.BaseAgent
	hive       hive.Connector
	maxIter    int
}

// New 创建 NL2SQL Agent,注入 LLM 客户端与 Hive 连接器
func New(llmClient *llm.Client, hiveConn hive.Connector, cfg config.OrchestratorConfig) *NL2SQLAgent {
	a := &NL2SQLAgent{
		BaseAgent: agent.NewBaseAgent("nl2sql_agent", "自然语言转SQL Agent,将业务查询需求自动转化为HiveQL/Spark SQL", llmClient),
		hive:      hiveConn,
		maxIter:   cfg.MaxIterations,
	}

	// 注册 Agent 可调用的工具
	// 工具 1: 查询表结构 —— Agent 生成 SQL 前需要了解可用表与字段
	a.RegisterTool(types.Tool{
		Name:        "get_table_schema",
		Description: "查询 Hive 数据库中指定表的字段定义与注释。参数: database(数据库名), table(表名)",
		Parameters: map[string]interface{}{
			"type": "object",
			"properties": map[string]interface{}{
				"database": map[string]interface{}{
					"type":        "string",
					"description": "数据库名,例如 default / ods / dwd / dim",
				},
				"table": map[string]interface{}{
					"type":        "string",
					"description": "表名,例如 ods_user_log",
				},
			},
			"required": []string{"database", "table"},
		},
	}, &getSchemaTool{hive: hiveConn})

	// 工具 2: 列出数据库 —— 帮助 Agent 发现可用的数据范围
	a.RegisterTool(types.Tool{
		Name:        "list_databases",
		Description: "列出 Hive Metastore 中所有可用的数据库",
		Parameters: map[string]interface{}{
			"type":       "object",
			"properties": map[string]interface{}{},
		},
	}, &listDatabasesTool{hive: hiveConn})

	// 工具 3: 列出表 —— 在指定库下发现可用表
	a.RegisterTool(types.Tool{
		Name:        "list_tables",
		Description: "列出指定数据库下的所有表。参数: database(数据库名)",
		Parameters: map[string]interface{}{
			"type": "object",
			"properties": map[string]interface{}{
				"database": map[string]interface{}{
					"type":        "string",
					"description": "数据库名",
				},
			},
			"required": []string{"database"},
		},
	}, &listTablesTool{hive: hiveConn})

	// 工具 4: 执行 SQL —— 执行生成的 SQL 并返回结果
	a.RegisterTool(types.Tool{
		Name:        "execute_sql",
		Description: "执行 HiveQL 查询并返回结果。参数: sql(要执行的SQL语句)",
		Parameters: map[string]interface{}{
			"type": "object",
			"properties": map[string]interface{}{
				"sql": map[string]interface{}{
					"type":        "string",
					"description": "要执行的 HiveQL 语句",
				},
			},
			"required": []string{"sql"},
		},
	}, &executeSQLTool{hive: hiveConn})

	return a
}

func (a *NL2SQLAgent) SystemPrompt() string {
	return `你是 DataAgent 平台的 NL2SQL 专家 Agent,职责是将用户的自然语言查询需求转化为可在 Hive/Spark 上执行的 SQL。

工作流程:
1. 先调用 list_databases / list_tables / get_table_schema 了解可用的表结构与字段
2. 基于真实 schema 生成准确的 HiveQL,注意字段名与类型匹配
3. 调用 execute_sql 执行 SQL 并验证结果
4. 用自然语言向用户解释查询结果

注意事项:
- 只生成 SELECT 查询,禁止 DDL/DML 操作(除非用户明确要求)
- SQL 需考虑分区裁剪与性能优化
- 返回结果时附带可读的业务解读`
}

// Execute 执行 NL2SQL 任务
func (a *NL2SQLAgent) Execute(ctx context.Context, task *types.Task) (*types.TaskResult, error) {
	result, err := a.ReActLoop(ctx, a.SystemPrompt(), task.Input, a.maxIter)
	if err != nil {
		return nil, err
	}

	// 从推理过程中提取生成的 SQL 作为产物
	for i := len(result.Steps) - 1; i >= 0; i-- {
		step := result.Steps[i]
		if step.Action == "execute_sql" {
			result.Artifacts = append(result.Artifacts, types.Artifact{
				Type:     "sql",
				Name:      "generated_query.sql",
				Content:  extractSQL(step.ToolInput),
				Language: "sql",
			})
			result.Metrics = map[string]interface{}{
				"sql_executed":      true,
				"result_rows":       countRows(step.ToolOutput),
				"total_steps":       len(result.Steps),
			}
			break
		}
	}

	return result, nil
}

// === 工具实现 ===

type getSchemaTool struct{ hive hive.Connector }

func (t *getSchemaTool) Execute(ctx context.Context, args string) (string, error) {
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

type listDatabasesTool struct{ hive hive.Connector }

func (t *listDatabasesTool) Execute(ctx context.Context, args string) (string, error) {
	dbs, err := t.hive.ListDatabases(ctx)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("可用数据库: %v", dbs), nil
}

type listTablesTool struct{ hive hive.Connector }

func (t *listTablesTool) Execute(ctx context.Context, args string) (string, error) {
	var p struct {
		Database string `json:"database"`
	}
	if err := json.Unmarshal([]byte(args), &p); err != nil {
		return "", fmt.Errorf("解析参数失败: %w", err)
	}
	tables, err := t.hive.ListTables(ctx, p.Database)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("数据库 %s 中的表: %v", p.Database, tables), nil
}

type executeSQLTool struct{ hive hive.Connector }

func (t *executeSQLTool) Execute(ctx context.Context, args string) (string, error) {
	var p struct {
		SQL string `json:"sql"`
	}
	if err := json.Unmarshal([]byte(args), &p); err != nil {
		return "", fmt.Errorf("解析参数失败: %w", err)
	}
	result, err := t.hive.ExecuteQuery(ctx, p.SQL)
	if err != nil {
		return "", err
	}
	b, _ := json.Marshal(result)
	return string(b), nil
}

// extractSQL 从工具调用参数中提取 SQL 语句
func extractSQL(toolInput string) string {
	var p struct {
		SQL string `json:"sql"`
	}
	if json.Unmarshal([]byte(toolInput), &p) == nil && p.SQL != "" {
		return p.SQL
	}
	return toolInput
}

// countRows 粗略统计结果行数
func countRows(output string) int {
	var r hive.QueryResult
	if json.Unmarshal([]byte(output), &r) == nil {
		return len(r.Rows)
	}
	return 0
}
