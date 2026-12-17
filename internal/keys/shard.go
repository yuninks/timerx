package keys

import (
	"fmt"
	"hash/crc32"
)

// 分片数和哈希算法是持久化协议的一部分。单分片保留原始前缀。
func ShardPrefix(prefix string, index, count int) string {
	if count == 1 {
		return prefix
	}
	return fmt.Sprintf("%s:shard:%d:%d", prefix, count, index)
}

func ShardIndex(id string, count int) int {
	return int(crc32.ChecksumIEEE([]byte(id)) % uint32(count))
}
