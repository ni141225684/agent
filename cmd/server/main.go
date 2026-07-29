package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/dataagent/dataagent/internal/agent"
	"github.com/dataagent/dataagent/internal/agent/etl"
	"github.com/dataagent/dataagent/internal/agent/nl2sql"
	"github.com/dataagent/dataagent/internal/agent/ops"
	"github.com/dataagent/dataagent/internal/agent/quality"
	"github.com/dataagent/dataagent/internal/api"
	"github.com/dataagent/dataagent/internal/bigdata/flink"
	"github.com/dataagent/dataagent/internal/bigdata/hdfs"
	"github.com/dataagent/dataagent/internal/bigdata/hive"
	"github.com/dataagent/dataagent/internal/bigdata/spark"
	"github.com/dataagent/dataagent/internal/config"
	"github.com/dataagent/dataagent/internal/llm"
	"github.com/dataagent/dataagent/internal/logger"
	"github.com/dataagent/dataagent/internal/storage"
	"github.com/gin-gonic/gin"
	"github.com/sirupsen/logrus"
)

func main() {
	configPath := flag.String("config", "configs/config.yaml", "配置文件路径")
	flag.Parse()

	// 1. 加载配置
	cfg, err := config.Load(*configPath)
	if err != nil {
		fmt.Printf("加载配置失败: %v\n", err)
		os.Exit(1)
	}

	// 2. 初始化日志
	if err := logger.Init(cfg.Log); err != nil {
		fmt.Printf("初始化日志失败: %v\n", err)
		os.Exit(1)
	}
	log := logrus.WithField("component", "main")
	log.Info("DataAgent 智能大数据开发 Agent 平台启动中...")

	// 3. 初始化存储层
	store := storage.NewMemoryStore("data/dataagent.json")
	log.Info("存储层初始化完成 (内存+JSON持久化)")

	// 4. 初始化大数据组件连接器
	hiveConn := hive.New(cfg.BigData.Hive)
	sparkConn := spark.New(cfg.BigData.Spark)
	flinkConn := flink.New(cfg.BigData.Flink)
	hdfsConn := hdfs.New(cfg.BigData.HDFS)
	log.Info("大数据组件连接器初始化完成: Hive / Spark / Flink / HDFS")

	// 5. 初始化 LLM 客户端
	llmClient := llm.NewClient(cfg.LLM)
	if cfg.LLM.APIKey == "" || cfg.LLM.APIKey == "${LLM_API_KEY}" {
		log.Warn("未配置 LLM API Key,将使用 Mock 模式运行(可设置环境变量 LLM_API_KEY 启用真实模型)")
	}

	// 6. 创建 Agent 编排器
	orch := agent.NewOrchestrator(cfg.Orchestrator, store)

	// 7. 注册四大专业 Agent
	nl2sqlAgent := nl2sql.New(llmClient, hiveConn, cfg.Orchestrator)
	etlAgent := etl.New(llmClient, sparkConn, hdfsConn, cfg.Orchestrator)
	qualityAgent := quality.New(llmClient, hiveConn, cfg.Orchestrator)
	opsAgent := ops.New(llmClient, flinkConn, sparkConn, cfg.Orchestrator)

	orch.RegisterAgent(nl2sqlAgent)
	orch.RegisterAgent(etlAgent)
	orch.RegisterAgent(qualityAgent)
	orch.RegisterAgent(opsAgent)
	log.Info("已注册 4 个专业 Agent: NL2SQL / ETL / 数据质量 / DataOps")

	// 8. 启动 HTTP 服务
	gin.SetMode(cfg.Server.Mode)
	r := gin.Default()
	server := api.NewServer(orch)
	server.RegisterRoutes(r)

	// 静态文件服务 (前端)
	if _, err := os.Stat("web"); err == nil {
		r.Static("/static", "web")
		r.GET("/", func(c *gin.Context) {
			c.File("web/index.html")
		})
	}

	addr := fmt.Sprintf("%s:%d", cfg.Server.Host, cfg.Server.Port)

	// 9. 优雅退出
	go func() {
		log.Infof("HTTP 服务监听: http://%s", addr)
		log.Infof("API 文档: http://%s/api/v1/agents", addr)
		if err := r.Run(addr); err != nil {
			log.WithError(err).Fatal("HTTP 服务启动失败")
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Info("DataAgent 正在关闭...")
	_ = context.Background()
	log.Info("DataAgent 已关闭")
}
