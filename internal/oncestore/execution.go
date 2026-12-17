package oncestore

import (
	"context"
	"encoding/json"
	"time"

	"github.com/yuninks/timerx/internal/queue"
	"github.com/yuninks/timerx/internal/scripts"
	"github.com/yuninks/timerx/internal/tasklock"
)

// Execution 保留领取时的原始数据。比较原始字节可以防止旧回调删除并发写入的新版本。
type Execution struct {
	delivery queue.Delivery
	lock     *tasklock.Lock
	raw      string
	payload  payload
	valid    bool
}

func (e *Execution) Valid() bool { return e.valid }
func (e *Execution) Data() any   { return e.payload.Data }

// Load 原子校验锁、凭据和计划。损坏的数据交由 Finalize 转入死信。
func (o *Store) Load(ctx context.Context, d queue.Delivery, lock *tasklock.Lock) (*Execution, error) {
	keys := []string{o.names.DataPrefix + d.Task, o.names.Schedule, lock.Key(), o.queue.ReceiptKey()}
	ttl := o.policy.Timeout + time.Minute
	raw, err := o.redis.Eval(ctx, scripts.Load(), keys, d.Task, ttl.Milliseconds(), lock.Token(), d.ID).Text()
	if err != nil {
		return nil, err
	}
	e := &Execution{delivery: d, lock: lock, raw: raw}
	e.valid = json.Unmarshal([]byte(raw), &e.payload) == nil
	return e, nil
}

// 同一脚本内校验版本、写入重试或死信并确认凭据，响应丢失后可安全重放。
func (o *Store) Finalize(parent context.Context, e *Execution, resp *Response, panicked bool) queue.Result {
	d, lock, raw := e.delivery, e.lock, e.raw
	dataKey := o.names.DataPrefix + d.Task
	decision := retryDecision{reason: "invalid JSON"}
	if e.valid {
		decision = o.decideRetry(d.Task, e.payload, resp, panicked)
	}
	retry, reason := decision.retry, decision.reason
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), queue.OpTimeout)
	defer cancel()
	keys := append(o.queue.AckKeys(), dataKey, o.names.Schedule, lock.Key(), o.names.Dead())
	args := []any{d.ID, lock.Token(), raw, reason, "complete"}
	if retry != nil {
		args[4] = string(unchanged)
		args = append(args, retry.data, retry.expire.Milliseconds(), retry.nextTime.UnixMilli())
	}

	for attempt := 0; ; attempt++ {
		n, err := o.redis.Eval(ctx, scripts.Finalize(), keys, args...).Int()
		if err == nil && n >= 0 {
			return queue.Finalized
		}
		o.log.Errorf(ctx, "finalize %s result=%d: %v", d.Task, n, err)
		if n < 0 || attempt >= 3 {
			return queue.Requeue
		}
		select {
		case <-ctx.Done():
			return queue.Requeue
		case <-time.After((100 * time.Millisecond) << attempt):
		}
	}
}
