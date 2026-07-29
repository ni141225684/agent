package api

import (
	"net/http"

	"github.com/dataagent/dataagent/internal/agent"
	"github.com/gin-gonic/gin"
	"github.com/sirupsen/logrus"
)

// Server REST API 服务
type Server struct {
	orch *agent.Orchestrator
	log  *logrus.Entry
}

func NewServer(orch *agent.Orchestrator) *Server {
	return &Server{
		orch: orch,
		log:  logrus.WithField("component", "api"),
	}
}

// RegisterRoutes 注册所有 API 路由
func (s *Server) RegisterRoutes(r *gin.Engine) {
	// 健康检查
	r.GET("/health", s.health)

	// API v1 路由组
	v1 := r.Group("/api/v1")
	{
		// Agent 管理
		v1.GET("/agents", s.listAgents)

		// 任务管理
		v1.POST("/tasks", s.submitTask)
		v1.GET("/tasks", s.listTasks)
		v1.GET("/tasks/:id", s.getTask)
		v1.GET("/tasks/:id/result", s.getTaskResult)
	}
}

func (s *Server) health(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"status":  "ok",
		"service": "DataAgent",
		"version": "1.0.0",
	})
}

func (s *Server) listAgents(c *gin.Context) {
	agents := s.orch.ListAgents()
	c.JSON(http.StatusOK, gin.H{
		"agents": agents,
		"total":  len(agents),
	})
}

type submitTaskRequest struct {
	Type    string                 `json:"type" binding:"required"`
	Input   string                 `json:"input" binding:"required"`
	Context map[string]interface{} `json:"context"`
}

func (s *Server) submitTask(c *gin.Context) {
	var req submitTaskRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	result, err := s.orch.SubmitTask(c.Request.Context(), req.Type, req.Input, req.Context)
	if err != nil {
		s.log.WithError(err).Error("任务提交失败")
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"code":   0,
		"result": result,
	})
}

func (s *Server) listTasks(c *gin.Context) {
	limit := 20
	tasks, err := s.orch.ListTasks(limit)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"tasks": tasks,
		"total": len(tasks),
	})
}

func (s *Server) getTask(c *gin.Context) {
	id := c.Param("id")
	task, err := s.orch.GetTask(id)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if task == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "任务不存在"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"task": task})
}

func (s *Server) getTaskResult(c *gin.Context) {
	id := c.Param("id")
	result, err := s.orch.GetResult(id)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if result == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "结果不存在"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"result": result})
}
