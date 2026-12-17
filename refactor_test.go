package timerx

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/yuninks/timerx/internal/testredis"
)

func TestOnceStorageProtocol(t *testing.T) {
	ctx := context.Background()
	client := testredis.Client(t, "protocol")
	o, err := InitOnce(ctx, client, "protocol", nil, WithAllowNilFunc(true))
	require.NoError(t, err)
	defer o.Close()
	first := time.Now().UTC().Add(time.Minute)
	last := first.Add(time.Minute)
	times := []time.Time{last, first}
	require.NoError(t, o.SaveByList(ctx, "mail", "abc[:]123", times, "正文", 1))
	require.Equal(t, last, times[0], "不能修改调用方的切片")
	// 独立写出旧版本协议，防止键名与读写实现一起变化而漏报。
	const member = "mail[:]abc[:]123"
	const dataKey = "timer:{protocol}:once_data:" + member
	score, err := client.ZScore(ctx, "timer:{protocol}:once_zset", member).Result()
	require.NoError(t, err)
	require.Equal(t, float64(last.UnixMilli()), score)
	raw, err := client.Get(ctx, dataKey).Bytes()
	require.NoError(t, err)
	var payload map[string]any
	require.NoError(t, json.Unmarshal(raw, &payload))
	require.Len(t, payload, 5)
	require.NotEmpty(t, payload["Version"])
	require.Equal(t, "list", payload["JobType"])
	require.Equal(t, "正文", payload["Data"])
	require.Equal(t, float64(1), payload["RunCount"])
	require.Equal(t, []any{first.Format(time.RFC3339Nano), last.Format(time.RFC3339Nano)}, payload["TaskTimes"])
	ttl, err := client.PTTL(ctx, dataKey).Result()
	require.NoError(t, err)
	require.InDelta(t, 32*time.Minute, ttl, float64(5*time.Second))
}

func TestConcurrentShutdown(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	client := testredis.Client(t, "parallel-close")
	started, release := make(chan struct{}), make(chan struct{})
	worker := onceWorkerFunc(func(ctx context.Context, _ OnceTaskType, _ string, _ any) *OnceWorkerResp {
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	})
	o, err := InitOnce(ctx, client, "parallel-close", worker, WithLogger(silentLogger{}))
	require.NoError(t, err)
	defer o.Close()
	require.NoError(t, o.Save(ctx, "kind", "id", 0, nil))
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	results := make(chan error, 12)
	for range cap(results) {
		go func() { results <- o.Shutdown(ctx) }()
	}
	select {
	case <-o.shards[0].queue.Draining():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.Empty(t, results)
	close(release)
	for range cap(results) {
		select {
		case err := <-results:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	require.Zero(t, client.Exists(ctx, "timer:{parallel-close}:once_data:kind[:]id").Val())
}

func TestStartCancelledCluster(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	client := redis.NewClient(&redis.Options{Addr: "localhost:0"})
	defer client.Close()
	c, err := NewCluster(ctx, client, "cancel-start", WithShards(3))
	require.NoError(t, err)
	cancel()
	require.ErrorIs(t, c.Start(), context.Canceled)
	require.ErrorIs(t, c.Start(), context.Canceled)
	c.Stop()
}

func TestPublicScheduleCompatibility(t *testing.T) {
	now := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	next, err := GetNextTime(now, JobData{JobType: JobTypeEveryMonth, Day: 31, Hour: 8, Minute: 10, Second: 15})
	require.NoError(t, err)
	require.Equal(t, time.Date(2026, 2, 28, 8, 10, 15, 0, time.UTC), *next)
	_, err = GetNextTime(now, JobData{JobType: JobTypeEveryWeek, Weekday: 8})
	require.ErrorIs(t, err, ErrWeekday)
	_, err = GetCronSche("0 0 * * *", nil)
	require.ErrorIs(t, err, ErrCronParser)
}
