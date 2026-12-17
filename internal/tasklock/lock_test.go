package tasklock_test

import (
	"context"
	"testing"
	"time"

	"github.com/yuninks/timerx/internal/tasklock"
	"github.com/yuninks/timerx/internal/testredis"
	"github.com/yuninks/timerx/logger"
)

func TestDistributedLockLoss(t *testing.T) {
	ctx := context.Background()
	r := testredis.Client(t, "lease_loss")
	const key = "timer:{lease_loss}:lock"
	lock, err := tasklock.Acquire(ctx, r, logger.NewLogger(), key, time.Minute, time.Hour)
	if err != nil || lock == nil {
		t.Fatal(err)
	}
	defer lock.Unlock()
	if err = r.Set(ctx, key, "new-owner", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-lock.Context().Done():
	case <-time.After(6 * time.Second):
		t.Fatal("lock loss was not signalled")
	}
	lock.Unlock()
	if r.Get(ctx, key).Val() != "new-owner" {
		t.Fatal("old holder released another owner's lock")
	}
}
