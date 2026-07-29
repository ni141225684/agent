package agent

import (
	"context"
	"fmt"
	"time"

	"github.com/dataagent/dataagent/internal/llm"
	"github.com/dataagent/dataagent/internal/types"
	"github.com/sirupsen/logrus"
)

// Agent 是所有专业 Agent 的统一接口
// 采用 ReAct (Reasoning + Acting) 模式,使 Agent 能够:
//  1. 思考(Thought): 分析当前状态与目标
//  2. 行动(Action): 调用工具执行具体操作
//  3. 观察(Observation): 获取工具返回结果并进入下一轮推理
type Agent interface {
	Name() string
	Description() string
	Tools() []types.Tool
	SystemPrompt() string
	Execute(ctx context.Context, task *types.Task) (*types.TaskResult, error)
}

// ToolExecutor 工具执行器接口,每个工具实现具体的执行逻辑
type ToolExecutor interface {
	Execute(ctx context.Context, args string) (string, error)
}

// BaseAgent 提供所有 Agent 的公共能力: LLM 调用、工具执行、推理轨迹记录
type BaseAgent struct {
	name        string
	description string
	llm         *llm.Client
	tools       map[string]ToolExecutor
	toolDefs    []types.Tool
	log         *logrus.Entry
}

// NewBaseAgent 创建基础 Agent
func NewBaseAgent(name, description string, llmClient *llm.Client) *BaseAgent {
	return &BaseAgent{
		name:        name,
		description: description,
		llm:         llmClient,
		tools:       make(map[string]ToolExecutor),
		log:         logrus.WithField("agent", name),
	}
}

// RegisterTool 注册工具及其定义
func (b *BaseAgent) RegisterTool(def types.Tool, exec ToolExecutor) {
	b.tools[def.Name] = exec
	b.toolDefs = append(b.toolDefs, def)
}

func (b *BaseAgent) Name() string        { return b.name }
func (b *BaseAgent) Description() string { return b.description }

// Tools 返回工具定义列表
func (b *BaseAgent) Tools() []types.Tool {
	return b.toolDefs
}

// ReActLoop ReAct 推理循环
// 这是 Agent 的核心执行引擎,循环执行 思考->行动->观察 直至任务完成
func (b *BaseAgent) ReActLoop(ctx context.Context, systemPrompt, userInput string, maxIter int) (*types.TaskResult, error) {
	messages := []types.Message{
		{Role: "system", Content: systemPrompt},
		{Role: "user", Content: userInput},
	}

	result := &types.TaskResult{
		AgentName: b.name,
		Steps:     []types.StepTrace{},
	}

	for step := 1; step <= maxIter; step++ {
		// 1. 思考: 调用 LLM 决策下一步动作
		msg, err := b.llm.Chat(ctx, messages, b.Tools())
		if err != nil {
			b.log.WithError(err).Warn("LLM 调用失败,切换到 Mock 模式")
			msg, err = b.llm.MockChat(ctx, messages, b.Tools())
			if err != nil {
				return nil, fmt.Errorf("步骤 %d LLM 调用失败: %w", step, err)
			}
		}

		messages = append(messages, msg)

		// 2. 判断是否需要调用工具
		if len(msg.ToolCalls) == 0 {
			// 无工具调用,说明 Agent 已得出最终结论
			result.Output = msg.Content
			result.Steps = append(result.Steps, types.StepTrace{
				Step:      step,
				Thought:   msg.Content,
				Timestamp: time.Now(),
			})
			b.log.Infof("Agent 在第 %d 步完成任务", step)
			return result, nil
		}

		// 3. 行动: 执行工具调用
		for _, call := range msg.ToolCalls {
			startTs := time.Now()
			trace := types.StepTrace{
				Step:      step,
				Thought:   msg.Content,
				Action:    call.Function.Name,
				ToolInput: call.Function.Arguments,
				Timestamp: startTs,
			}

			b.log.WithFields(logrus.Fields{
				"step": step,
				"tool": call.Function.Name,
				"args": call.Function.Arguments,
			}).Info("调用工具")

			exec, ok := b.tools[call.Function.Name]
			if !ok {
				trace.ToolOutput = fmt.Sprintf("错误: 未找到工具 %s", call.Function.Name)
			} else {
				out, err := exec.Execute(ctx, call.Function.Arguments)
				if err != nil {
					trace.ToolOutput = fmt.Sprintf("工具执行失败: %v", err)
				} else {
					trace.ToolOutput = out
				}
			}

			trace.DurationMs = time.Since(startTs).Milliseconds()
			result.Steps = append(result.Steps, trace)

			// 4. 观察: 将工具结果回传给 LLM
			messages = append(messages, types.Message{
				Role:       "tool",
				Content:    trace.ToolOutput,
				ToolCallID: call.ID,
			})
		}
	}

	result.Output = "Agent 达到最大推理轮次,任务未能在限定步数内完成"
	return result, nil
}
