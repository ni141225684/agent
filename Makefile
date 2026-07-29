.PHONY: build run test lint clean fmt vet help

APP_NAME := dataagent
BUILD_DIR := bin
MAIN_PATH := cmd/server

## build: 编译生成可执行文件
build:
	go build -o $(BUILD_DIR)/$(APP_NAME) ./$(MAIN_PATH)

## run: 直接运行服务
run:
	go run ./$(MAIN_PATH) -config configs/config.yaml

## test: 运行所有测试
test:
	go test ./... -v -count=1

## test-cover: 运行测试并生成覆盖率报告
test-cover:
	go test ./... -coverprofile=coverage.out
	go tool cover -html=coverage.out -o coverage.html

## fmt: 格式化代码
fmt:
	go fmt ./...

## vet: 静态检查
vet:
	go vet ./...

## lint: 代码检查 (fmt + vet)
lint: fmt vet

## clean: 清理构建产物
clean:
	rm -rf $(BUILD_DIR) coverage.out coverage.html data/

## tidy: 整理依赖
tidy:
	go mod tidy

## help: 显示帮助信息
help:
	@grep -E '^## ' $(MAKEFILE_LIST) | sed 's/## //' | awk -F':' ' {printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2}'
