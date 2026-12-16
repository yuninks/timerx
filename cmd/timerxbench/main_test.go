package main

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestPercentiles(t *testing.T) {
	if stats(nil) != (quantiles{}) {
		t.Fatal("empty sample")
	}
	x := make([]float64, 100)
	for i := range x {
		x[i] = float64(100 - i)
	}
	if got := stats(x); got != (quantiles{50, 95, 99, 100}) {
		t.Fatal(got)
	}
}

func TestTrackerConcurrent(t *testing.T) {
	r := &report{DueAt: time.Now().Add(-time.Second), PerInstance: make([]int, 2)}
	tr := &tracker{report: r, seen: make([]bool, 2)}
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(1)
		go func() { defer wg.Done(); consumer{tr, i % 2}.execute(context.Background(), "0") }()
	}
	wg.Wait()
	w := consumer{tr, 0}
	w.execute(context.Background(), "unknown")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w.execute(ctx, "1")
	if r.Completed != 1 || r.Duplicates != 19 || r.Cancelled != 1 || r.Unexpected != 1 || len(tr.starts) != 1 || tr.active != 0 {
		t.Fatalf("%+v", r)
	}
}

func TestOffsetsAndKeys(t *testing.T) {
	r := &report{Prefix: "test", Config: config{Mode: "once", Rate: 2000, Shards: 3}}
	if key(r, 1) != "timer:{test:shard:3:1}:once" || r.Config.offset(3) != time.Millisecond {
		t.Fatal("unexpected key or offset")
	}
	r.Config.Shards = 1
	r.Config.Rate = 0
	if key(r, 0) != "timer:{test}:once" || r.Config.offset(999) != 0 {
		t.Fatal("unexpected burst key or offset")
	}
}

func TestElectionClassification(t *testing.T) {
	tr := &tracker{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	tr.Errorf(ctx, "getLeaderLock lock.Lock err:%+v", redis.Nil)
	tr.Errorf(ctx, "getLeaderLock lock.Lock err:%+v", context.Canceled)
	tr.Errorf(ctx, "unrelated error: %v", redis.Nil)
	if tr.elections.Load() != 2 || tr.logs.Load() != 1 {
		t.Fatal("unexpected log classification")
	}
}
