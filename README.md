# DataAgent - 智能大数据开发 Agent 平台

> 聚焦大数据与 AI 融合,基于 Agent 编程革新传统数据开发与运维模式,助力数据驱动落地。

DataAgent 是一个将 **AI Agent** 与 **大数据基础组件** 深度融合的智能数据开发平台。它通过多 Agent 协作编排,将自然语言意图自动转化为数据查询、ETL 开发、质量检测与运维操作,大幅降低数据使用门槛,推动团队 AI 化转型。

## 核心特性

- **多 Agent 协同编排**: 基于 ReAct (Reasoning + Acting) 模式的 Agent 框架,支持思考-行动-观察的自主推理循环
- **四大专业 Agent**: 覆盖数据开发全链路
  - `NL2SQL Agent` — 自然语言转 SQL,自动获取表结构并执行查询
  - `ETL Agent` — 自然语言生成 Spark/PySpark 数据加工脚本并提交作业
  - `数据质量 Agent` — 完整性/准确性/及时性/一致性四维质量监控
  - `DataOps Agent` — Flink/Spark 作业状态监控与异常自愈
- **大数据组件全连接**: Hive / Spark / Flink / HDFS 连接器,接口化设计,支持 Mock 演示与真实集群接入
- **LLM 协议兼容**: 兼容 OpenAI Chat Completions 协议,支持 OpenAI / Azure / 本地部署模型
- **零外部依赖启动**: 内置 Mock 模式与内存存储,无需真实大数据集群即可完整体验 Agent 推理流程
- **可视化推理轨迹**: 完整记录 Agent 每一步思考、工具调用与结果,支持审计与可观测

## 系统架构

```
┌─────────────────────────────────────────────────────────┐
│                    Web UI / REST API                     │
│              (任务提交 · 推理轨迹 · 结果展示)              │
├─────────────────────────────────────────────────────────┤
│                   Agent Orchestrator                     │
│         (任务路由 · 并发调度 · 生命周期管理)                │
├──────────┬──────────┬──────────────┬────────────────────┤
│ NL2SQL   │   ETL    │   Quality    │      DataOps       │
│  Agent   │  Agent   │    Agent     │       Agent        │
│ ReAct    │  ReAct   │    ReAct     │       ReAct        │
├──────────┴──────────┴──────────────┴────────────────────┤
│                   LLM Client (OpenAI 兼容)                │
├──────────┬──────────┬──────────────┬────────────────────┤
│   Hive   │  Spark   │    Flink     │       HDFS         │
│Connector │Connector │  Connector   │    Connector       │
└──────────┴──────────┴──────────────┴────────────────────┘
```

## 技术栈

| 层级 | 技术选型 |
|------|---------|
| 后端语言 | Go 1.21+ |
| Web 框架 | Gin |
| Agent 框架 | 自研 ReAct 循环引擎 |
| LLM 接入 | OpenAI 兼容协议 (支持 GPT / 通义千问 / 本地模型) |
| 大数据组件 | Hive · Spark · Flink · HDFS |
| 存储 | 内存 + JSON 持久化 (零外部依赖) |
| 配置管理 | Viper |
| 日志 | Logrus |

## 快速开始

### 环境要求

- Go 1.21+
- (可选) LLM API Key —— 未配置时自动使用 Mock 模式

### 编译运行

```bash
# 1. 安装依赖
go mod tidy

# 2. 编译
make build

# 3. 运行 (默认 Mock 模式,无需 LLM Key)
make run

# 或直接运行二进制
./bin/dataagent -config configs/config.yaml
```

启动后访问 http://localhost:8080 即可使用 Web 界面。

### 启用真实 LLM

```bash
# 设置环境变量 (支持任何 OpenAI 兼容服务)
export LLM_API_KEY="your-api-key"

# 修改 configs/config.yaml 中的 llm 配置
# api_base / model 按需调整
```

### 运行测试

```bash
# 全部测试
make test

# 覆盖率报告
make test-cover
```

## 项目结构

```
dataagent/
├── cmd/
│   └── server/
│       └── main.go              # 程序入口,组装所有组件
├── internal/
│   ├── agent/                   # Agent 核心框架
│   │   ├── agent.go             # BaseAgent + ReAct 推理循环
│   │   ├── orchestrator.go      # Agent 编排器 (路由/调度/持久化)
│   │   ├── nl2sql/              # NL2SQL Agent + 工具链
│   │   ├── etl/                 # ETL Agent + 工具链
│   │   ├── quality/             # 数据质量 Agent + 工具链
│   │   └── ops/                 # DataOps Agent + 工具链
│   ├── bigdata/                 # 大数据组件连接层
│   │   ├── hive/                # Hive Metastore 连接器
│   │   ├── spark/               # Spark 作业管理连接器
│   │   ├── flink/               # Flink 作业管理连接器
│   │   └── hdfs/                # HDFS 文件操作连接器
│   ├── llm/                     # LLM 客户端 (OpenAI 兼容)
│   ├── api/                     # REST API 服务
│   ├── storage/                 # 任务存储 (内存+持久化)
│   ├── config/                  # 配置管理
│   ├── types/                   # 公共类型定义
│   └── logger/                  # 日志组件
├── web/
│   └── index.html               # Web 交互界面
├── configs/
│   └── config.yaml              # 配置文件
├── .github/workflows/ci.yml     # GitHub Actions CI
├── Makefile
├── go.mod
└── LICENSE
```

## API 接口

| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/health` | 健康检查 |
| GET | `/api/v1/agents` | 列出所有已注册 Agent |
| POST | `/api/v1/tasks` | 提交任务 |
| GET | `/api/v1/tasks` | 列出最近任务 |
| GET | `/api/v1/tasks/:id` | 查询任务详情 |
| GET | `/api/v1/tasks/:id/result` | 查询任务结果 |

### 提交任务示例

```bash
curl -X POST http://localhost:8080/api/v1/tasks \
  -H "Content-Type: application/json" \
  -d '{
    "type": "nl2sql",
    "input": "查询过去7天各品类的订单总额"
  }'
```

## 使用示例

### NL2SQL — 自然语言查询数据

```
输入: "查询过去7天各品类的订单总额"

Agent 推理过程:
  Step 1: 调用 list_databases → 发现 ods/dwd/dim 等数仓分层
  Step 2: 调用 list_tables(dwd) → 发现 dwd_order_detail 表
  Step 3: 调用 get_table_schema(dwd, dwd_order_detail) → 获取字段定义
  Step 4: 调用 execute_sql(生成的SQL) → 执行查询返回结果
  Step 5: 输出业务解读

产物: generated_query.sql
```

### ETL — 智能数据管道生成

```
输入: "生成从ODS用户日志到DWD用户行为明细的ETL管道"

Agent 推理过程:
  Step 1: 调用 list_hdfs_dir → 查看源数据目录
  Step 2: 调用 generate_pipeline_code → 生成 Spark 作业脚本
  Step 3: 调用 submit_spark_job → 提交到 Spark 集群执行

产物: etl_pipeline.py (PySpark 脚本)
```

### 数据质量 — 自动化质量检测

```
输入: "检查ods_user_log表的完整性"

Agent 推理过程:
  Step 1: 调用 check_table_schema → 获取表结构
  Step 2: 调用 run_quality_check(completeness) → 执行完整性检测
  Step 3: 生成质量报告

产物: quality_report.json (含完整性率/空值数/检测通过率)
```

### DataOps — 智能运维监控

```
输入: "查看所有Flink流任务运行状态"

Agent 推理过程:
  Step 1: 调用 list_flink_jobs → 获取作业列表
  Step 2: 逐个调用 get_flink_job_status → 检查状态
  Step 3: 汇总异常并输出运维建议

产物: ops_monitoring.json (含运行中/失败作业数)
```

## 设计亮点

### 1. ReAct 推理引擎
Agent 不只是简单调用 LLM,而是通过 **思考(Thought)→ 行动(Action)→ 观察(Observation)** 的循环,自主决策调用哪些工具、如何组合工具,实现复杂任务的分步求解。每一步推理轨迹都被完整记录,支持审计与可观测。

### 2. 接口化的大数据连接层
每个大数据组件 (Hive/Spark/Flink/HDFS) 都通过 `Connector` 接口抽象,Agent 只依赖接口而非具体实现。当前内置 Mock 实现(无需真实集群即可演示),接入真实集群时只需实现接口即可,符合开闭原则。

### 3. 工具注册与 Function Calling
每个 Agent 通过 `RegisterTool` 注册专属工具,工具定义采用 OpenAI Function Calling 的 JSON Schema 格式,LLM 可自主选择并调用工具,实现 Agent 与大数据组件的桥接。

### 4. 任务编排与路由
`Orchestrator` 根据任务类型自动路由到对应 Agent,统一管理任务生命周期(创建→执行→存储→查询),支持并发控制与超时管理。

## 扩展指南

### 接入真实 Hive 集群

在 `internal/bigdata/hive/hive.go` 的 `New` 函数中,替换 `MockConnector` 为基于 HiveServer2 Thrift 的真实实现:

```go
func New(cfg config.HiveConfig) Connector {
    // 真实集群: 返回 NewThriftConnector(cfg)
    // 演示模式: 返回 NewMockConnector()
}
```

### 新增专业 Agent

1. 在 `internal/agent/` 下新建包,实现 `agent.Agent` 接口
2. 在 `New` 构造函数中通过 `RegisterTool` 注册工具
3. 在 `cmd/server/main.go` 中注册到 Orchestrator

### 新增 LLM 提供商

`internal/llm/client.go` 已兼容 OpenAI 协议,对接 Azure / 通义千问 / 本地 vLLM 等只需修改 `api_base` 与 `api_key`。

## License

[MIT](LICENSE)
