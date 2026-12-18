// Package keys 统一管理 Redis 键名和任务编码。
package keys

import (
	"fmt"
	"strings"
)

// Redis 集群以第一对花括号内的内容分槽，业务前缀不能破坏这个边界。
func SanitizePrefix(prefix string) string {
	return strings.NewReplacer("{", "_", "}", "_").Replace(prefix)
}

// Names 保存共享同一个 Redis 哈希标签的键名和前缀。
type Names struct {
	Prefix           string
	Schedule         string
	Ready            string
	History          string
	Instances        string
	ProcessingPrefix string
	LockPrefix       string
	DataPrefix       string
}

// New 生成指定任务模式下的键。
func New(prefix, mode string) Names {
	prefix = SanitizePrefix(prefix)
	base := fmt.Sprintf("timer:{%s}:%s_", prefix, mode)
	lockPrefix := base + "lock:"
	if mode == "cluster" {
		lockPrefix = base + "lock_task_"
	}
	return Names{
		Prefix:           prefix,
		Schedule:         base + "zset",
		Ready:            base + "list",
		History:          base + "execinfo",
		Instances:        base + "instances",
		ProcessingPrefix: base + "processing:",
		LockPrefix:       lockPrefix,
		DataPrefix:       base + "data:",
	}
}

const Separator = "[:]"

func Task(taskType, taskID string) string {
	return taskType + Separator + taskID
}

// ParseTask 只切分首个分隔符，允许任务 ID 自身包含分隔符。
func ParseTask(key string) (string, string, error) {
	kind, id, ok := strings.Cut(key, Separator)
	if !ok || id == "" {
		return "", "", fmt.Errorf("invalid key format: %s", key)
	}
	return kind, id, nil
}

// Processing 返回实例处理队列的键，同一队列的键必须位于同一槽。
func (s Names) Processing(id string) string { return s.ProcessingPrefix + id }
func (s Names) Dead() string                { return s.Ready + ":dead" }

func (s Names) Incoming(id string) string  { return s.Processing(id) + ":incoming" }
func (s Names) Receipts(id string) string  { return s.Processing(id) + ":receipts" }
func (s Names) Unknown(task string) string { return s.Ready + ":unknown:" + task }

// AckKeys 的键顺序是领取、确认、回收和原子收尾脚本的共同约定。
func (s Names) AckKeys(id string) []string {
	key := s.Processing(id)
	return []string{key, key + ":receipts", key + ":leases", s.Ready}
}
