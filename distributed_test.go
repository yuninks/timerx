package timerx

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	_ "time/tzdata"

	"github.com/redis/go-redis/v9"
)

func TestDistributedValidation(t *testing.T) {
	ctx := context.Background()
	r := redis.NewClient(&redis.Options{Addr: "localhost:0"})
	defer r.Close()
	c, err := NewCluster(ctx, r, "validate", WithLogger(silentLogger{}))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop()
	cb := func(context.Context, any) error { return nil }
	if err := c.EverySpace(ctx, "x", time.Millisecond, cb, nil); !errors.Is(err, ErrIntervalTime) {
		t.Fatal(err)
	}
	if err := c.EverySpace(ctx, "x", time.Second, nil, nil); !errors.Is(err, ErrCallbackEmpty) {
		t.Fatal(err)
	}
	if err := c.Cron(ctx, "x", "0 0 31 2 *", cb, nil); !errors.Is(err, ErrCronExpression) {
		t.Fatal(err)
	}
	var won atomic.Int32
	var group sync.WaitGroup
	for range 50 {
		group.Add(1)
		go func() {
			defer group.Done()
			if err := c.EverySpace(ctx, "same", time.Hour, cb, nil); err == nil {
				won.Add(1)
			} else if err != ErrTaskIdExists {
				t.Error(err)
			}
		}()
	}
	group.Wait()
	if won.Load() != 1 {
		t.Fatalf("registrations: %d", won.Load())
	}
	if err = c.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err = c.Start(); err == nil {
		t.Fatal("started after shutdown")
	}
	o, err := InitOnce(ctx, r, "validate", nil, WithAllowNilFunc(true), WithLogger(silentLogger{}))
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	if err = o.SaveByList(ctx, "t", "x", []time.Time{time.Now().Add(time.Hour)}, nil, -1); err != ErrRunCount {
		t.Fatal(err)
	}
	if err = o.Delete("bad[:]type", "x"); err == nil {
		t.Fatal("accepted ambiguous task type")
	}
	if _, id, err := o.parseRedisKey("t[:]a[:]b"); err != nil || id != "a[:]b" {
		t.Fatal(id, err)
	}
}

func TestDistributedDST(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2024, 3, 10, 0, 0, 0, 0, loc)
	got, err := GetNextTime(now, JobData{JobType: JobTypeEveryDay, Hour: 2, Minute: 30})
	if err != nil || !got.Equal(time.Date(2024, 3, 11, 2, 30, 0, 0, loc)) {
		t.Fatal(got, err)
	}
}

func TestDistributedLeaseRecovery(t *testing.T) {
	ctx := context.Background()
	r := regressionRedis(t, "lease")
	q := newTaskQueue(r, silentLogger{}, "timer:{lease}:list", "timer:{lease}:instances", "timer:{lease}:p:", "a")
	q.heartbeat(ctx)
	r.LPush(ctx, q.listKey, "same", "same")
	a, err := q.pop(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := q.pop(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if a.id == b.id {
		t.Fatal("receipt reused")
	}
	q.active.Delete(a.id)
	r.ZAdd(ctx, q.processingKey+":leases", redis.Z{Member: a.id, Score: 1}, redis.Z{Member: b.id, Score: 1})
	r.LPush(ctx, q.processingKey+":incoming", "lost")
	q.reconcile(ctx)
	if r.LLen(ctx, q.listKey).Val() != 2 || r.LIndex(ctx, q.processingKey, 0).Val() != b.id {
		t.Fatal("did not recover orphan or moved live delivery")
	}
	q.finish(ctx, a, true)
	q.finish(ctx, b, false)
	if r.LLen(ctx, q.listKey).Val() != 2 || r.LLen(ctx, q.processingKey).Val() != 0 {
		t.Fatal("stale nack duplicated task")
	}
}

func TestDistributedStartupAndDrain(t *testing.T) {
	ctx := context.Background()
	r := regressionRedis(t, "drain")
	c, err := NewCluster(ctx, r, "drain", WithLogger(silentLogger{}), WithTimeout(100*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop()
	r.LPush(ctx, c.listKey, "late")
	if c.leader != nil || c.queue.ready() {
		t.Fatal("started before Start")
	}
	if err = c.Start(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, func() bool { return r.LLen(ctx, c.queue.processingKey).Val() == 1 }, "unknown task")
	release := make(chan struct{})
	var count atomic.Int32
	timedOut := make(chan struct{}, 2)
	err = c.EverySpace(ctx, "late", time.Hour, func(ctx context.Context, _ any) error {
		count.Add(1)
		<-ctx.Done()
		timedOut <- struct{}{}
		<-release
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-timedOut:
	case <-time.After(4 * time.Second):
		t.Fatal("late registration lost")
	}
	r.LPush(ctx, c.listKey, "late")
	waitFor(t, 2*time.Second, func() bool {
		return r.LLen(ctx, c.listKey).Val() == 0 && r.LLen(ctx, c.queue.processingKey).Val() == 1 && r.LLen(ctx, c.queue.processingKey+":incoming").Val() == 0
	}, "overlap not skipped")
	done := make(chan error, 1)
	go func() { done <- c.Shutdown(ctx) }()
	select {
	case <-done:
		t.Fatal("early shutdown")
	case <-time.After(150 * time.Millisecond):
	}
	close(release)
	select {
	case err = <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("shutdown timeout")
	}
	if count.Load() != 1 || r.LLen(ctx, c.queue.processingKey).Val() != 0 {
		t.Fatal("lock or ack failure")
	}
}

func TestDistributedOnceFinalize(t *testing.T) {
	for _, retry := range []bool{false, true} {
		t.Run(fmt.Sprint(retry), func(t *testing.T) {
			ctx := context.Background()
			r := regressionRedis(t, "final")
			hook := &failEvalHook{arg: "complete"}
			hook.remain.Store(1)
			r.AddHook(hook)
			var calls atomic.Int32
			o, err := InitOnce(ctx, r, "final", onceWorkerFunc(func(_ context.Context, _ OnceTaskType, id string, _ any) *OnceWorkerResp {
				if id != "a[:]b" {
					t.Error(id)
				}
				if calls.Add(1) == 1 {
					panic("test")
				}
				return nil
			}), WithLogger(silentLogger{}), WithPanicRetry(retry))
			if err != nil {
				t.Fatal(err)
			}
			defer o.Close()
			if err = o.Save(ctx, "t", "a[:]b", 0, nil); err != nil {
				t.Fatal(err)
			}
			waitFor(t, 5*time.Second, func() bool {
				return hook.remain.Load() == 0 && r.LLen(ctx, o.queue.processingKey).Val() == 0 && r.Exists(ctx, "timer:{final}:once_data:t[:]a[:]b").Val() == 0
			}, "CAS + ACK")
			want := int32(1)
			dead := int64(1)
			if retry {
				want = 2
				dead = 0
			}
			if calls.Load() != want || r.LLen(ctx, o.listKey+":dead").Val() != dead {
				t.Fatal(calls.Load(), dead)
			}
		})
	}
}

func TestDistributedShards(t *testing.T) {
	ctx := context.Background()
	r := regressionRedis(t, "shard:shard:2:0")
	regressionRedis(t, "shard:shard:2:1")
	o, err := InitOnce(ctx, r, "shard", nil, WithLogger(silentLogger{}), WithShards(2), WithAllowNilFunc(true))
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	for i := range 12 {
		id := fmt.Sprint(i)
		if err = o.Create(ctx, "x", id, time.Hour, id); err != nil {
			t.Fatal(err)
		}
		if v, e := o.Get("x", id); e != nil || v != id {
			t.Fatal(v, e)
		}
	}
	for _, s := range o.shards {
		if r.ZCard(ctx, s.zsetKey).Val() == 0 {
			t.Fatal("empty shard", s.zsetKey)
		}
	}
	for i := range 12 {
		if err = o.Delete("x", fmt.Sprint(i)); err != nil {
			t.Fatal(err)
		}
	}
	for _, s := range o.shards {
		if r.ZCard(ctx, s.zsetKey).Val() != 0 {
			t.Fatal("delete routed incorrectly")
		}
	}
}

func TestDistributedLeaderAndBurst(t *testing.T) {
	ctx := context.Background()
	r := regressionRedis(t, "burst")
	c, err := NewCluster(ctx, r, "burst", WithLogger(silentLogger{}), WithBatchSize(2))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop()
	const key = "timer:{burst}:leader"
	r.Set(ctx, key, "current", time.Minute)
	for i := range 12 {
		id := fmt.Sprint(i)
		if err = c.EverySpace(ctx, id, time.Hour, func(context.Context, any) error { return nil }, nil); err != nil {
			t.Fatal(err)
		}
		r.ZAdd(ctx, c.zsetKey, redis.Z{Member: id, Score: 1})
	}
	if c.schedule(key, "stale") == nil || r.LLen(ctx, c.listKey).Val() != 0 {
		t.Fatal("stale leader dispatched")
	}
	if err = c.schedule(key, "current"); err != nil {
		t.Fatal(err)
	}
	if r.LLen(ctx, c.listKey).Val() != 12 || r.ZCard(ctx, c.zsetKey).Val() != 12 {
		t.Fatal("burst not drained or next time missing")
	}
	if err = c.schedule(key, "current"); err != nil || r.LLen(ctx, c.listKey).Val() != 12 {
		t.Fatal("duplicate", err)
	}
}

func TestDistributedRedisClusterShards(t *testing.T) {
	ctx := context.Background()
	client := redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{"localhost:7001", "localhost:7002", "localhost:7003"}, DialTimeout: time.Second})
	defer client.Close()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Skipf("Redis Cluster unavailable: %v", err)
	}
	prefix := fmt.Sprintf("reg_multi_%d", time.Now().UnixNano())
	defer func() {
		err := client.ForEachMaster(ctx, func(ctx context.Context, r *redis.Client) error {
			keys, err := r.Keys(ctx, "timer:{"+prefix+":shard:*").Result()
			if err != nil {
				return err
			}
			for _, key := range keys {
				if err := client.Del(ctx, key).Err(); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Error(err)
		}
	}()
	var calls atomic.Int32
	o, err := InitOnce(ctx, client, prefix, onceWorkerFunc(func(context.Context, OnceTaskType, string, any) *OnceWorkerResp { calls.Add(1); return nil }), WithShards(3), WithBatchSize(2), WithLogger(silentLogger{}))
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	slots := map[int64]bool{}
	for _, v := range o.shards {
		slot, err := client.ClusterKeySlot(ctx, v.zsetKey).Result()
		if err != nil {
			t.Fatal(err)
		}
		slots[slot] = true
	}
	if len(slots) != 3 {
		t.Fatal("expected 3 distinct slots", slots)
	}
	for i := range 30 {
		if err = o.Save(ctx, "t", fmt.Sprint(i), 0, nil); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 8*time.Second, func() bool { return calls.Load() == 30 }, "sharded dispatch")
	if err = o.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	for _, v := range o.shards {
		if client.LLen(ctx, v.queue.processingKey).Val() != 0 || client.ZCard(ctx, v.executeInfoKey).Val() == 0 {
			t.Fatal("shard failed", v.keyPrefix)
		}
	}
}

func TestDistributedLockLoss(t *testing.T) {
	ctx := context.Background()
	r := regressionRedis(t, "lease_loss")
	const key = "timer:{lease_loss}:lock"
	lock, err := acquire(ctx, r, silentLogger{}, key, time.Minute, time.Hour)
	if err != nil || lock == nil {
		t.Fatal(err)
	}
	defer lock.unlock()
	if err = r.Set(ctx, key, "new-owner", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-lock.ctx.Done():
	case <-time.After(6 * time.Second):
		t.Fatal("lock loss was not signalled")
	}
	lock.unlock()
	if r.Get(ctx, key).Val() != "new-owner" {
		t.Fatal("old holder released another owner's lock")
	}
}

func TestDistributedShutdownDeadline(t *testing.T) {
	ctx := context.Background()
	r := regressionRedis(t, "deadline")
	started, cancelled := make(chan struct{}), make(chan struct{})
	o, err := InitOnce(ctx, r, "deadline", onceWorkerFunc(func(ctx context.Context, _ OnceTaskType, _ string, _ any) *OnceWorkerResp {
		close(started)
		<-ctx.Done()
		close(cancelled)
		return nil
	}), WithLogger(silentLogger{}))
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	if err = o.Save(ctx, "t", "a", 0, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("not started")
	}
	limit, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if err = o.Shutdown(limit); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("not cancelled")
	}
	if err = o.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}
