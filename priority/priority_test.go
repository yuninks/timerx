package priority

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/yuninks/timerx/internal/testredis"
	"github.com/yuninks/timerx/logger"
)

func getRedis(t *testing.T) *redis.Client {
	t.Helper()
	client := redis.NewClient(testredis.Options())
	t.Cleanup(func() { client.Close() })
	if err := client.Ping(context.Background()).Err(); err != nil {
		t.Skip(err)
	}
	return client
}

func TestPriority(t *testing.T) {
	ctx := context.Background()
	client := getRedis(t)
	prefix := fmt.Sprintf("priority-test-%d", time.Now().UnixNano())
	low, err := InitPriority(ctx, client, prefix, 1, WithUpdateInterval(100*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Del(ctx, low.redisKey)
	defer low.Close()
	high, err := InitPriority(ctx, client, prefix, 10, WithUpdateInterval(100*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer high.Close()
	assert.Eventually(t, func() bool {
		return high.IsLatest(ctx) && !low.IsLatest(ctx)
	}, 5*time.Second, 50*time.Millisecond)
}

// MockRedisClient 模拟Redis客户端
type MockRedisClient struct {
	redis.UniversalClient
	mock.Mock
}

func (m *MockRedisClient) Eval(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	arguments := m.Called(ctx, script, keys, args)
	return arguments.Get(0).(*redis.Cmd)
}

func (m *MockRedisClient) Get(ctx context.Context, key string) *redis.StringCmd {
	arguments := m.Called(ctx, key)
	return arguments.Get(0).(*redis.StringCmd)
}

func (m *MockRedisClient) Set(ctx context.Context, key string, value any, expiration time.Duration) *redis.StatusCmd {
	arguments := m.Called(ctx, key, value, expiration)
	return arguments.Get(0).(*redis.StatusCmd)
}

func TestInitPriority(t *testing.T) {
	ctx := context.Background()

	// 测试正常初始化
	client := getRedis(t)
	priority, err := InitPriority(ctx, client, t.Name(), 100)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Del(ctx, priority.redisKey)
	defer priority.Close()
	assert.NotNil(t, priority)
	assert.Equal(t, int64(100), priority.priority)
}

func TestSetPriorityScenarios(t *testing.T) {
	testCases := []struct {
		name           string
		currentRedis   any
		newPriority    int64
		expectedStatus string
		expectedValue  int64
	}{
		{
			name:           "首次设置优先级",
			currentRedis:   nil, // Redis中不存在key
			newPriority:    100,
			expectedStatus: "SET",
			expectedValue:  100,
		},
		{
			name:           "更新更高优先级",
			currentRedis:   "50", // Redis中存在较低优先级
			newPriority:    100,
			expectedStatus: "RESET",
			expectedValue:  100,
		},
		{
			name:           "保持相同优先级",
			currentRedis:   "100", // Redis中存在相同优先级
			newPriority:    100,
			expectedStatus: "UPDATE",
			expectedValue:  100,
		},
		{
			name:           "忽略较低优先级",
			currentRedis:   "150", // Redis中存在更高优先级
			newPriority:    100,
			expectedStatus: "NOAUCH",
			expectedValue:  150,
		},
	}

	ctx := context.Background()

	client := getRedis(t)
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// 直接调用脚本，避免后台刷新在断言前改变当前优先级。
			p := &Priority{redis: client, redisKey: "timer:{" + t.Name() + "}:priority_", ctx: ctx, priority: tc.newPriority, expireTime: time.Minute, logger: logger.NewLogger()}
			defer client.Del(ctx, p.redisKey)
			if tc.currentRedis != nil {
				if err := client.Set(ctx, p.redisKey, tc.currentRedis, time.Minute).Err(); err != nil {
					t.Fatal(err)
				}
			} else if err := client.Del(ctx, p.redisKey).Err(); err != nil {
				t.Fatal(err)
			}
			status, err := p.setPriority()
			assert.NoError(t, err)
			assert.Equal(t, tc.expectedStatus, status)
			value, err := p.getCurrentPriority()
			assert.NoError(t, err)
			assert.Equal(t, tc.expectedValue, value)
		})
	}
}

// 并发安全测试
func TestConcurrentAccess(t *testing.T) {
	ctx := context.Background()

	client := getRedis(t)
	priority, err := InitPriority(ctx, client, t.Name(), 100)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Del(ctx, priority.redisKey)
	defer priority.Close()
	assert.Eventually(t, func() bool { return priority.IsLatest(ctx) }, 5*time.Second, 50*time.Millisecond)
	// 并发读取IsLatest
	var wg sync.WaitGroup
	results := make(chan bool, 100)

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- priority.IsLatest(ctx)
		}()
	}

	wg.Wait()
	close(results)

	// 所有结果应该相同
	firstResult := <-results
	for result := range results {

		assert.Equal(t, firstResult, result)
	}
}

// 错误处理测试
func TestErrorScenarios(t *testing.T) {
	ctx := context.Background()
	t.Run("Redis连接失败", func(t *testing.T) {
		client := new(MockRedisClient)
		failure := errors.New("redis connection refused")
		client.On("Eval", ctx, mock.Anything, mock.Anything, mock.Anything).Return(redis.NewCmdResult(nil, failure)).Once()
		p := &Priority{redis: client, ctx: ctx, logger: logger.NewLogger(), redisKey: "test", expireTime: time.Minute}
		_, err := p.setPriority()
		assert.ErrorIs(t, err, failure)
		client.AssertExpectations(t)
	})
	t.Run("Redis返回值解析错误", func(t *testing.T) {
		client := new(MockRedisClient)
		client.On("Get", ctx, "test").Return(redis.NewStringResult("invalid", nil)).Once()
		p := &Priority{redis: client, ctx: ctx, redisKey: "test"}
		_, err := p.getCurrentPriority()
		assert.Error(t, err)
		client.AssertExpectations(t)
	})
}
