package hdfs

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/dataagent/dataagent/internal/config"
	"github.com/sirupsen/logrus"
)

// HDFS (Hadoop Distributed File System) 是大数据平台的底层存储基石,提供高吞吐、
// 高可靠、可水平扩展的分布式文件系统。Hive / Spark / Flink 等引擎的输入输出
// 数据大多存储在 HDFS 之上(如 /user/hive/warehouse 下的数据文件)。本 Connector
// 封装常用的目录浏览、文件读写、创建、删除等操作,对 Agent 提供统一的文件系统能力。

// Connector 定义 HDFS 文件操作的统一接口
type Connector interface {
	// ListDir 列出指定目录下的所有文件与子目录
	ListDir(ctx context.Context, path string) ([]FileInfo, error)
	// ReadFile 读取文件内容
	ReadFile(ctx context.Context, path string) ([]byte, error)
	// WriteFile 写入文件,若文件已存在则覆盖
	WriteFile(ctx context.Context, path string, data []byte) error
	// Mkdir 创建目录,支持递归创建父目录
	Mkdir(ctx context.Context, path string) error
	// Delete 删除文件或空目录
	Delete(ctx context.Context, path string) error
}

// FileInfo 描述文件或目录的元信息
type FileInfo struct {
	Name    string    `json:"name"`     // 名称(不含路径前缀)
	IsDir   bool      `json:"is_dir"`
	Size    int64     `json:"size"`     // 字节数,目录为 0
	ModTime time.Time `json:"mod_time"` // 最后修改时间
}

// fsEntry 内存文件系统节点
type fsEntry struct {
	name    string
	isDir   bool
	content []byte
	children map[string]*fsEntry
	modTime  time.Time
}

// MockConnector 基于内存 map 实现的虚拟 HDFS 文件系统,用于无真实集群环境下的演示。
// 启动时在 /user/hive/warehouse 下预置示例数据文件,模拟 Hive 数仓存储结构。
type MockConnector struct {
	cfg  config.HDFSConfig
	root *fsEntry
	log  *logrus.Entry
	mu   sync.RWMutex
}

// New 创建 HDFS Connector,默认返回 Mock 实现。
// 后续可扩展真实 WebHDFS / Hadoop RPC 客户端 (http://namenode:9870/webhdfs/v1)。
func New(cfg config.HDFSConfig) Connector {
	log := logrus.WithField("component", "hdfs")
	log.Infof("初始化 HDFS Connector,namenode=%s user=%s", cfg.NameNode, cfg.User)

	mc := &MockConnector{
		cfg:  cfg,
		root: &fsEntry{name: "", isDir: true, children: make(map[string]*fsEntry), modTime: time.Now()},
		log:  log,
	}
	mc.seed()
	return mc
}

// seed 在虚拟文件系统中预置示例数据文件,模拟 Hive warehouse 目录结构
func (m *MockConnector) seed() {
	m.Mkdir(context.Background(), "/user/hive/warehouse/ods_user_log")
	m.Mkdir(context.Background(), "/user/hive/warehouse/dwd_order_detail")
	m.Mkdir(context.Background(), "/user/hive/warehouse/dim_product")

	// 模拟 Hive 表的数据文件(ORC/Parquet 在 Mock 中以可读文本表示)
	m.WriteFile(context.Background(), "/user/hive/warehouse/dim_product/part-00000.csv",
		[]byte("product_id,product_name,category,price\nP10001,iPhone 15 Pro,手机数码,8999.00\nP10002,MacBook Pro 14,电脑办公,14999.00\n"))
	m.WriteFile(context.Background(), "/user/hive/warehouse/ods_user_log/part-00000.log",
		[]byte("1001|2024-01-01 10:00:00|click|home|ios\n1002|2024-01-01 10:01:23|cart|cart|android\n"))
	m.WriteFile(context.Background(), "/user/hive/warehouse/dwd_order_detail/part-00000.csv",
		[]byte("order_id,user_id,product_id,amount,create_time\nORD20240101001,1001,P10001,8999.00,2024-01-01 10:05:00\n"))
}

// splitPath 将 HDFS 路径拆分为目录段,例如 /a/b/c -> ["a","b","c"]
func splitPath(path string) []string {
	path = strings.Trim(path, "/")
	if path == "" {
		return nil
	}
	return strings.Split(path, "/")
}

// walkTo 沿路径找到节点,isCreate=true 时创建中间目录
func (m *MockConnector) walkTo(segs []string, isCreate bool) (*fsEntry, error) {
	cur := m.root
	for _, seg := range segs {
		if seg == "" {
			continue
		}
		child, ok := cur.children[seg]
		if !ok {
			if !isCreate {
				return nil, fmt.Errorf("路径不存在: %s", "/"+strings.Join(segs, "/"))
			}
			child = &fsEntry{
				name:     seg,
				isDir:    true,
				children: make(map[string]*fsEntry),
				modTime:  time.Now(),
			}
			cur.children[seg] = child
		}
		cur = child
	}
	return cur, nil
}

// ListDir 列出指定目录下的所有文件与子目录
func (m *MockConnector) ListDir(ctx context.Context, path string) ([]FileInfo, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	segs := splitPath(path)
	dir, err := m.walkTo(segs, false)
	if err != nil {
		m.log.WithError(err).WithField("path", path).Warn("ListDir 失败")
		return nil, err
	}
	if !dir.isDir {
		err := fmt.Errorf("路径 %s 不是目录", path)
		m.log.WithError(err).Warn("ListDir 失败")
		return nil, err
	}

	infos := make([]FileInfo, 0, len(dir.children))
	for _, child := range dir.children {
		infos = append(infos, FileInfo{
			Name:    child.name,
			IsDir:   child.isDir,
			Size:    int64(len(child.content)),
			ModTime: child.modTime,
		})
	}
	m.log.WithFields(logrus.Fields{"path": path, "count": len(infos)}).Info("列出目录")
	return infos, nil
}

// ReadFile 读取文件内容
func (m *MockConnector) ReadFile(ctx context.Context, path string) ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	segs := splitPath(path)
	if len(segs) == 0 {
		err := fmt.Errorf("路径不能为空")
		m.log.WithError(err).Warn("ReadFile 失败")
		return nil, err
	}

	dir, err := m.walkTo(segs[:len(segs)-1], false)
	if err != nil {
		m.log.WithError(err).WithField("path", path).Warn("ReadFile 失败")
		return nil, err
	}

	name := segs[len(segs)-1]
	entry, ok := dir.children[name]
	if !ok {
		err := fmt.Errorf("文件 %s 不存在", path)
		m.log.WithError(err).Warn("ReadFile 失败")
		return nil, err
	}
	if entry.isDir {
		err := fmt.Errorf("路径 %s 是目录,无法读取", path)
		m.log.WithError(err).Warn("ReadFile 失败")
		return nil, err
	}

	m.log.WithFields(logrus.Fields{"path": path, "size": len(entry.content)}).Info("读取文件")
	return entry.content, nil
}

// WriteFile 写入文件,若文件已存在则覆盖
func (m *MockConnector) WriteFile(ctx context.Context, path string, data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	segs := splitPath(path)
	if len(segs) == 0 {
		err := fmt.Errorf("路径不能为空")
		m.log.WithError(err).Warn("WriteFile 失败")
		return err
	}

	// 自动创建父目录
	dir, err := m.walkTo(segs[:len(segs)-1], true)
	if err != nil {
		m.log.WithError(err).WithField("path", path).Warn("WriteFile 失败")
		return err
	}

	name := segs[len(segs)-1]
	entry, ok := dir.children[name]
	if !ok {
		entry = &fsEntry{name: name, children: make(map[string]*fsEntry)}
		dir.children[name] = entry
	}
	entry.isDir = false
	entry.content = data
	entry.modTime = time.Now()

	m.log.WithFields(logrus.Fields{"path": path, "size": len(data)}).Info("写入文件")
	return nil
}

// Mkdir 创建目录,支持递归创建父目录
func (m *MockConnector) Mkdir(ctx context.Context, path string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	segs := splitPath(path)
	if len(segs) == 0 {
		err := fmt.Errorf("路径不能为空")
		m.log.WithError(err).Warn("Mkdir 失败")
		return err
	}

	_, err := m.walkTo(segs, true)
	if err != nil {
		m.log.WithError(err).WithField("path", path).Warn("Mkdir 失败")
		return err
	}

	m.log.WithField("path", path).Info("创建目录")
	return nil
}

// Delete 删除文件或空目录
func (m *MockConnector) Delete(ctx context.Context, path string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	segs := splitPath(path)
	if len(segs) == 0 {
		err := fmt.Errorf("路径不能为空")
		m.log.WithError(err).Warn("Delete 失败")
		return err
	}

	dir, err := m.walkTo(segs[:len(segs)-1], false)
	if err != nil {
		m.log.WithError(err).WithField("path", path).Warn("Delete 失败")
		return err
	}

	name := segs[len(segs)-1]
	entry, ok := dir.children[name]
	if !ok {
		err := fmt.Errorf("路径 %s 不存在", path)
		m.log.WithError(err).Warn("Delete 失败")
		return err
	}

	if entry.isDir && len(entry.children) > 0 {
		err := fmt.Errorf("目录 %s 非空,无法删除", path)
		m.log.WithError(err).Warn("Delete 失败")
		return err
	}

	delete(dir.children, name)
	m.log.WithField("path", path).Info("删除路径")
	return nil
}
