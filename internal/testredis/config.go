// Package testredis 集中管理集成测试的专用 Redis 地址。
package testredis

import (
	"os"
	"strings"

	"github.com/redis/go-redis/v9"
)

// Options 返回单机测试配置，保留本地开发环境的默认值。
func Options() *redis.Options {
	addr := os.Getenv("TIMERX_TEST_REDIS")
	if addr == "" {
		addr = "localhost:6379"
	}
	password, ok := os.LookupEnv("TIMERX_TEST_PASSWORD")
	if !ok {
		password = "123456"
	}
	return &redis.Options{Addr: addr, Password: password}
}

// Seeds 返回按逗号分隔的集群入口。
func Seeds() []string {
	addrs := os.Getenv("TIMERX_TEST_CLUSTER")
	if addrs == "" {
		addrs = "localhost:7001,localhost:7002,localhost:7003"
	}
	return strings.Split(addrs, ",")
}
