package config

import (
	"fmt"
	"os"
	"strings"

	"github.com/spf13/viper"
)

// Config 全局配置
type Config struct {
	Server       ServerConfig       `mapstructure:"server"`
	LLM          LLMConfig          `mapstructure:"llm"`
	BigData      BigDataConfig      `mapstructure:"bigdata"`
	Storage      StorageConfig      `mapstructure:"storage"`
	Orchestrator OrchestratorConfig `mapstructure:"orchestrator"`
	Log          LogConfig          `mapstructure:"log"`
}

type ServerConfig struct {
	Host string `mapstructure:"host"`
	Port int    `mapstructure:"port"`
	Mode string `mapstructure:"mode"`
}

type LLMConfig struct {
	Provider    string  `mapstructure:"provider"`
	APIBase     string  `mapstructure:"api_base"`
	APIKey      string  `mapstructure:"api_key"`
	Model       string  `mapstructure:"model"`
	Temperature float64 `mapstructure:"temperature"`
	MaxTokens   int     `mapstructure:"max_tokens"`
	Timeout     int     `mapstructure:"timeout"`
}

type BigDataConfig struct {
	Spark SparkConfig `mapstructure:"spark"`
	Flink FlinkConfig `mapstructure:"flink"`
	Hive  HiveConfig  `mapstructure:"hive"`
	HDFS  HDFSConfig  `mapstructure:"hdfs"`
}

type SparkConfig struct {
	Master  string `mapstructure:"master"`
	WebUI   string `mapstructure:"web_ui"`
	AppName string `mapstructure:"app_name"`
}

type FlinkConfig struct {
	JobManager  string `mapstructure:"jobmanager"`
	Parallelism int    `mapstructure:"parallelism"`
}

type HiveConfig struct {
	MetastoreURI string `mapstructure:"metastore_uri"`
	Warehouse    string `mapstructure:"warehouse"`
}

type HDFSConfig struct {
	NameNode string `mapstructure:"namenode"`
	User     string `mapstructure:"user"`
}

type StorageConfig struct {
	Driver string `mapstructure:"driver"`
	DSN    string `mapstructure:"dsn"`
}

type OrchestratorConfig struct {
	MaxIterations int  `mapstructure:"max_iterations"`
	MaxConcurrent int  `mapstructure:"max_concurrent"`
	Timeout       int  `mapstructure:"timeout"`
	EnableStream  bool `mapstructure:"enable_stream"`
}

type LogConfig struct {
	Level    string `mapstructure:"level"`
	Format   string `mapstructure:"format"`
	Output   string `mapstructure:"output"`
	FilePath string `mapstructure:"file_path"`
}

// Load 加载配置文件,支持通过环境变量覆盖
func Load(path string) (*Config, error) {
	v := viper.New()
	v.SetConfigFile(path)
	v.AutomaticEnv()

	if err := v.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("读取配置文件失败: %w", err)
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("解析配置失败: %w", err)
	}

	// 展开 ${VAR} 形式的环境变量引用
	cfg.LLM.APIKey = expandEnv(cfg.LLM.APIKey)

	return &cfg, nil
}

// expandEnv 展开 ${VAR} 形式的环境变量
func expandEnv(s string) string {
	if strings.Contains(s, "${") {
		return os.Expand(s, func(key string) string {
			return os.Getenv(key)
		})
	}
	return s
}
