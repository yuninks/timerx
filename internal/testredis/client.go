package testredis

import (
	"context"
	"fmt"
	"testing"

	"github.com/redis/go-redis/v9"
)

// Client 建立独立测试连接并清理指定前缀。
func Client(t *testing.T, keyPrefix string) *redis.Client {
	t.Helper()
	client := redis.NewClient(Options())
	ctx := context.Background()
	if err := client.Ping(ctx).Err(); err != nil {
		client.Close()
		t.Skipf("redis not available: %v", err)
	}
	clean := func() {
		keys, _ := client.Keys(ctx, fmt.Sprintf("timer:{%s}:*", keyPrefix)).Result()
		if len(keys) > 0 {
			client.Del(ctx, keys...)
		}
	}
	clean()
	t.Cleanup(func() {
		clean()
		client.Close()
	})
	return client
}
