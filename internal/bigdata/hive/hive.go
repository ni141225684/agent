package hive

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/dataagent/dataagent/internal/config"
	"github.com/dataagent/dataagent/internal/types"
	"github.com/sirupsen/logrus"
)

// Hive 是大数据平台中的元数据中枢,负责管理所有结构化数据的库、表、分区与字段定义。
// Hive Metastore 通常与 Spark / Flink / Presto 等计算引擎共享元数据,使得上层应用
// 可以通过统一的 SQL 接口访问存储在 HDFS 上的数据。本 Connector 屏蔽底层 Thrift /
// JDBC 调用细节,对 Agent 暴露稳定的元数据查询与 SQL 执行接口。

// Connector 定义 Hive 元数据访问与查询的统一接口
type Connector interface {
	// ListDatabases 列出 Metastore 中所有数据库
	ListDatabases(ctx context.Context) ([]string, error)
	// ListTables 列出指定数据库下的所有表
	ListTables(ctx context.Context, db string) ([]string, error)
	// GetTableSchema 获取指定表的字段定义
	GetTableSchema(ctx context.Context, db, table string) (*types.TableSchema, error)
	// ExecuteQuery 执行 HiveQL 查询并返回结果
	ExecuteQuery(ctx context.Context, sql string) (QueryResult, error)
}

// QueryResult 表示 HiveQL 查询结果,以字符串矩阵形式返回,兼容不同数据类型
type QueryResult struct {
	Columns []string      `json:"columns"`
	Rows    [][]string    `json:"rows"`
	Latency time.Duration `json:"latency"`
}

// MockConnector 基于内存的 Hive 模拟实现,用于无真实集群环境下的演示与开发。
// 内置典型电商数仓 ODS / DWD / DIM 三层示例表,贴近真实业务场景。
type MockConnector struct {
	databases map[string][]string
	schemas   map[string]*types.TableSchema
	sample    map[string]QueryResult
	log       *logrus.Entry
	mu        sync.RWMutex
}

// New 根据配置创建 Hive Connector。当前默认返回 MockConnector,
// 后续可在此扩展分支接入真实 HiveServer2 / Metastore Thrift 客户端。
func New(cfg config.HiveConfig) Connector {
	log := logrus.WithField("component", "hive")
	log.Infof("初始化 Hive Connector,metastore=%s warehouse=%s", cfg.MetastoreURI, cfg.Warehouse)

	mc := &MockConnector{
		databases: make(map[string][]string),
		schemas:   make(map[string]*types.TableSchema),
		sample:    make(map[string]QueryResult),
		log:       log,
	}
	mc.seed()
	return mc
}

// seed 灌入电商数仓示例数据
func (m *MockConnector) seed() {
	m.databases["default"] = []string{"ods_user_log", "dwd_order_detail", "dim_product"}
	m.databases["ods"] = []string{"ods_user_log", "ods_order_log", "ods_payment_log"}
	m.databases["dwd"] = []string{"dwd_order_detail", "dwd_user_action", "dwd_payment_detail"}
	m.databases["dim"] = []string{"dim_product", "dim_user", "dim_region"}

	// ODS 层:用户行为日志,字段贴近埋点采集
	m.schemas["default.ods_user_log"] = &types.TableSchema{
		Database: "default",
		Table:    "ods_user_log",
		Comment:  "用户行为埋点日志明细表(ODS 层)",
		Columns: []types.ColumnDef{
			{Name: "user_id", Type: "bigint", Comment: "用户ID"},
			{Name: "event_time", Type: "timestamp", Comment: "事件发生时间"},
			{Name: "event_type", Type: "string", Comment: "事件类型: click/expose/cart/order"},
			{Name: "page_id", Type: "string", Comment: "页面ID"},
			{Name: "device", Type: "string", Comment: "设备类型: ios/android/web"},
		},
	}

	// DWD 层:订单明细宽表,经过清洗与维度退化
	m.schemas["default.dwd_order_detail"] = &types.TableSchema{
		Database: "default",
		Table:    "dwd_order_detail",
		Comment:  "订单明细宽表(DWD 层,已退化商品维度)",
		Columns: []types.ColumnDef{
			{Name: "order_id", Type: "string", Comment: "订单ID"},
			{Name: "user_id", Type: "bigint", Comment: "下单用户ID"},
			{Name: "product_id", Type: "string", Comment: "商品ID"},
			{Name: "amount", Type: "decimal(18,2)", Comment: "订单金额"},
			{Name: "create_time", Type: "timestamp", Comment: "订单创建时间"},
		},
	}

	// DIM 层:商品维度表
	m.schemas["default.dim_product"] = &types.TableSchema{
		Database: "default",
		Table:    "dim_product",
		Comment:  "商品维度表(DIM 层)",
		Columns: []types.ColumnDef{
			{Name: "product_id", Type: "string", Comment: "商品ID"},
			{Name: "product_name", Type: "string", Comment: "商品名称"},
			{Name: "category", Type: "string", Comment: "一级类目"},
			{Name: "price", Type: "decimal(18,2)", Comment: "售价"},
		},
	}

	// 预置若干查询结果,便于演示
	m.sample["SELECT * FROM default.dim_product LIMIT 5"] = QueryResult{
		Columns: []string{"product_id", "product_name", "category", "price"},
		Rows: [][]string{
			{"P10001", "iPhone 15 Pro", "手机数码", "8999.00"},
			{"P10002", "MacBook Pro 14", "电脑办公", "14999.00"},
			{"P10003", "AirPods Pro 2", "手机数码", "1899.00"},
			{"P10004", "小米手环 8", "智能穿戴", "239.00"},
			{"P10005", "戴森 V12", "家用电器", "3990.00"},
		},
	}
	m.sample["SELECT COUNT(*) AS cnt FROM default.ods_user_log"] = QueryResult{
		Columns: []string{"cnt"},
		Rows:    [][]string{{"10248576"}},
	}
}

// ListDatabases 列出所有数据库
func (m *MockConnector) ListDatabases(ctx context.Context) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	dbs := make([]string, 0, len(m.databases))
	for db := range m.databases {
		dbs = append(dbs, db)
	}
	m.log.WithField("count", len(dbs)).Info("列出数据库")
	return dbs, nil
}

// ListTables 列出指定数据库下的所有表
func (m *MockConnector) ListTables(ctx context.Context, db string) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	tables, ok := m.databases[db]
	if !ok {
		err := fmt.Errorf("数据库 %s 不存在", db)
		m.log.WithError(err).Warn("ListTables 失败")
		return nil, err
	}
	m.log.WithFields(logrus.Fields{"db": db, "count": len(tables)}).Info("列出表")
	return tables, nil
}

// GetTableSchema 获取表的字段定义
func (m *MockConnector) GetTableSchema(ctx context.Context, db, table string) (*types.TableSchema, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	key := fmt.Sprintf("%s.%s", db, table)
	schema, ok := m.schemas[key]
	if !ok {
		err := fmt.Errorf("表 %s 不存在", key)
		m.log.WithError(err).Warn("GetTableSchema 失败")
		return nil, err
	}
	m.log.WithFields(logrus.Fields{"db": db, "table": table, "cols": len(schema.Columns)}).Info("获取表结构")
	return schema, nil
}

// ExecuteQuery 执行 HiveQL 查询。命中预置结果时直接返回,否则返回空结果以模拟成功。
func (m *MockConnector) ExecuteQuery(ctx context.Context, sql string) (QueryResult, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	start := time.Now()
	m.log.WithField("sql", sql).Info("执行 HiveQL")

	if res, ok := m.sample[sql]; ok {
		res.Latency = time.Since(start)
		return res, nil
	}
	// 未命中预置查询时,返回空结果(模拟执行成功但无数据)
	return QueryResult{
		Columns: []string{},
		Rows:    [][]string{},
		Latency: time.Since(start),
	}, nil
}
