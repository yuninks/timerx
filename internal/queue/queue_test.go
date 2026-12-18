package queue

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/yuninks/timerx/internal/keys"
	"github.com/yuninks/timerx/internal/testredis"
	"github.com/yuninks/timerx/leader"
)

type silentLogger struct{}

func (silentLogger) Infof(ctx context.Context, format string, v ...any)  {}
func (silentLogger) Errorf(ctx context.Context, format string, v ...any) {}

func TestRegression_TaskQueue(t *testing.T) {
	client := testredis.Client(t, "reg_queue")
	ctx := context.Background()

	newQueue := func(instanceID string) *Queue {
		return New(client, silentLogger{}, keys.New("reg_queue", "once"), instanceID, 0)
	}
	a, b := newQueue("a"), newQueue("b")
	le, err := leader.InitLeader(ctx, client, "reg_queue", leader.WithLogger(silentLogger{}))
	if err != nil {
		t.Fatal(err)
	}
	defer le.Close()
	require.Eventually(t, le.IsLeader, 3*time.Second, 50*time.Millisecond)

	var deliveries []Delivery

	if a.Ready() {
		t.Error("queue should not be ready before heartbeat")
	}
	a.heartbeat(ctx)
	b.heartbeat(ctx)
	if !a.Ready() {
		t.Fatal("queue should be ready after heartbeat")
	}

	listLen := func() int64 {
		n, _ := client.LLen(ctx, a.names.Ready).Result()
		return n
	}
	processingLen := func(q *Queue) int64 {
		n, _ := client.LLen(ctx, q.processingKey).Result()
		return n
	}

	// 先进先出
	client.LPush(ctx, a.names.Ready, "t1")
	client.LPush(ctx, a.names.Ready, "t2")
	client.LPush(ctx, a.names.Ready, "t3")
	for _, want := range []string{"t1", "t2", "t3"} {
		got, err := a.pop(ctx)
		deliveries = append(deliveries, got)
		if err != nil || got.Task != want {
			t.Fatalf("pop got %q err:%v, want %q", got, err, want)
		}
	}
	if _, err := a.pop(ctx); err != redis.Nil {
		t.Errorf("pop empty err:%v, want redis.Nil", err)
	}

	// ack 移除，nack 放回
	a.complete(ctx, deliveries[0], Ack)
	a.complete(ctx, deliveries[1], Requeue)
	if processingLen(a) != 1 || listLen() != 1 {
		t.Errorf("processing=%d list=%d, want 1/1", processingLen(a), listLen())
	}

	// 有任务在执行时不整理
	a.reconcile(ctx)
	if processingLen(a) != 1 {
		t.Errorf("reconcile moved inflight task")
	}

	// 存活的实例不回收
	b.recoverDead(ctx, le)
	if processingLen(a) != 1 || listLen() != 1 {
		t.Errorf("alive instance recovered: processing=%d list=%d", processingLen(a), listLen())
	}

	// 失活时只重投有映射的任务，孤立凭据不能作为任务 ID 投递。
	require.NoError(t, client.LPush(ctx, a.processingKey, "orphan").Err())
	require.NoError(t, client.ZAdd(ctx, a.processingKey+":leases", redis.Z{Member: "orphan", Score: 1}).Err())
	client.ZAdd(ctx, a.names.Instances, redis.Z{Score: 1, Member: "a"})
	b.recoverDead(ctx, le)
	if processingLen(a) != 0 || listLen() != 2 {
		t.Errorf("dead instance not recovered: processing=%d list=%d", processingLen(a), listLen())
	}
	require.Equal(t, []string{"t2", "t3"}, client.LRange(ctx, a.names.Ready, 0, -1).Val())
	require.Zero(t, client.Exists(ctx, a.processingKey+":leases", a.names.Receipts("a")).Val())
	if exists, _ := client.ZScore(ctx, a.names.Instances, "a").Result(); exists != 0 {
		t.Errorf("dead instance not removed")
	}

	// 没有任务在执行时，遗留的任务放回
	client.LPush(ctx, b.processingKey+":incoming", "left1")
	b.reconcile(ctx)
	if client.LLen(ctx, b.processingKey+":incoming").Val() != 0 || processingLen(b) != 0 || listLen() != 3 {
		t.Errorf("reconcile requeue: processing=%d list=%d, want 0/3", processingLen(b), listLen())
	}
}
func TestDistributedLeaseRecovery(t *testing.T) {
	ctx := context.Background()
	r := testredis.Client(t, "lease")
	q := New(r, silentLogger{}, keys.New("lease", "once"), "a", 0)
	q.heartbeat(ctx)
	r.LPush(ctx, q.names.Ready, "same", "same")
	a, err := q.pop(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := q.pop(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if a.ID == b.ID {
		t.Fatal("receipt reused")
	}
	q.active.Delete(a.ID)
	r.ZAdd(ctx, q.processingKey+":leases", redis.Z{Member: a.ID, Score: 1}, redis.Z{Member: b.ID, Score: 1})
	r.LPush(ctx, q.processingKey+":incoming", "lost")
	q.reconcile(ctx)
	if r.LLen(ctx, q.names.Ready).Val() != 2 || r.LIndex(ctx, q.processingKey, 0).Val() != b.ID {
		t.Fatal("did not recover orphan or moved live Delivery")
	}
	q.complete(ctx, a, Requeue)
	q.complete(ctx, b, Ack)
	if r.LLen(ctx, q.names.Ready).Val() != 2 || r.LLen(ctx, q.processingKey).Val() != 0 {
		t.Fatal("stale nack duplicated task")
	}
}
