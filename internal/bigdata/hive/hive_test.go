package hive

import (
	"context"
	"testing"

	"github.com/dataagent/dataagent/internal/config"
)

// TestMockConnector_ListDatabases 测试 Hive Mock 连接器能正确返回数仓分层
func TestMockConnector_ListDatabases(t *testing.T) {
	conn := New(config.HiveConfig{
		MetastoreURI: "thrift://localhost:9083",
		Warehouse:    "/user/hive/warehouse",
	})
	dbs, err := conn.ListDatabases(context.Background())
	if err != nil {
		t.Fatalf("ListDatabases 失败: %v", err)
	}
	if len(dbs) == 0 {
		t.Fatal("期望返回非空数据库列表")
	}
	// 验证数仓分层: ods / dwd / dim
	want := map[string]bool{"ods": false, "dwd": false, "dim": false}
	for _, db := range dbs {
		want[db] = true
	}
	for db, found := range want {
		if !found {
			t.Errorf("期望包含数仓分层 %s", db)
		}
	}
}

// TestMockConnector_GetTableSchema 测试表结构查询返回正确的字段定义
func TestMockConnector_GetTableSchema(t *testing.T) {
	conn := New(config.HiveConfig{
		MetastoreURI: "thrift://localhost:9083",
		Warehouse:    "/user/hive/warehouse",
	})
	schema, err := conn.GetTableSchema(context.Background(), "default", "ods_user_log")
	if err != nil {
		t.Fatalf("GetTableSchema 失败: %v", err)
	}
	if schema == nil {
		t.Fatal("期望返回非空 schema")
	}
	if schema.Table != "ods_user_log" {
		t.Errorf("表名不匹配: got %s, want ods_user_log", schema.Table)
	}
	if len(schema.Columns) < 4 {
		t.Errorf("期望至少 4 个字段, got %d", len(schema.Columns))
	}
}

// TestMockConnector_ExecuteQuery 测试 SQL 查询执行
func TestMockConnector_ExecuteQuery(t *testing.T) {
	conn := New(config.HiveConfig{
		MetastoreURI: "thrift://localhost:9083",
		Warehouse:    "/user/hive/warehouse",
	})
	result, err := conn.ExecuteQuery(context.Background(), "SELECT COUNT(*) AS cnt FROM default.ods_user_log")
	if err != nil {
		t.Fatalf("ExecuteQuery 失败: %v", err)
	}
	if len(result.Columns) == 0 {
		t.Error("期望返回非空列名")
	}
	if len(result.Rows) == 0 {
		t.Error("期望返回结果行")
	}
}
