package timerx

import (
	"errors"
	"strconv"
	"time"

	"github.com/yuninks/timerx/internal/scripts"
)

// 限制每轮转移批次，避免积压时长时间占用 Redis。
const maxBatches = 32

func (o *onceShard) batchGetTasks() {
	key, token := o.leader.Lease()
	if token == "" {
		return
	}
	deadline := time.Now().Add(o.interval)
	for i := 0; i < maxBatches; i++ {
		select {
		case <-o.queue.Draining():
			return
		default:
		}
		n, err := o.redis.Eval(o.ctx, scripts.Dispatch(), []string{key, o.Keys.Schedule, o.Keys.Ready}, token, o.batchSize).Int()
		if err != nil {
			o.logger.Errorf(o.ctx, "batch dispatch: %v", err)
			return
		}
		if n < o.batchSize || time.Now().After(deadline) {
			return
		}
	}
}

// 仅在注册新任务或选主换届时补写计划，保留更早的待执行时间。
func (c *clusterShard) seed(keys []string, token string, now time.Time) error {
	var err error
	args := []any{token}
	flush := func() bool {
		if len(args) == 1 {
			return true
		}
		err = c.redis.Eval(c.ctx, scripts.Seed(), keys, args...).Err()
		if err != nil {
			return false
		}
		for i := 1; i < len(args); i += 2 {
			c.pending.Delete(args[i])
		}
		args = args[:1]
		return true
	}
	c.pending.Range(func(k, v any) bool {
		next, e := GetNextTime(now, *v.(registeredTask).JobData)
		if e != nil {
			c.logger.Errorf(c.ctx, "schedule %v: %v", k, e)
			return true
		}
		args = append(args, k, next.UnixMilli())
		return len(args) < 1+2*c.batchSize || flush()
	})
	if err == nil {
		flush()
	}
	return err
}

func (c *clusterShard) schedule(key, token string) error {
	keys := []string{key, c.Keys.Schedule, c.Keys.Ready}
	deadline := time.Now().Add(c.interval)
	for i := 0; i < maxBatches; i++ {
		select {
		case <-c.queue.Draining():
			return nil
		default:
		}
		// 提交时重新核对任期和原分数，避免请求重放时重复投递。
		rows, err := c.redis.Eval(c.ctx, scripts.Due(), keys, token, c.batchSize).StringSlice()
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return errors.New("missing server time")
		}
		ms, err := strconv.ParseInt(rows[0], 10, 64)
		if err != nil {
			return err
		}
		now := time.UnixMilli(ms).In(c.location)
		if i == 0 {
			if err = c.seed(keys, token, now); err != nil {
				return err
			}
		}
		if len(rows) == 1 {
			return nil
		}
		args := []any{token}
		for j := 1; j < len(rows); j += 2 {
			id := rows[j]
			var next int64
			if v, ok := c.registry.Load(id); ok {
				t, e := GetNextTime(now, *v.(registeredTask).JobData)
				if e != nil {
					c.logger.Errorf(c.ctx, "next %s: %v", id, e)
				} else {
					next = t.UnixMilli()
				}
			}
			args = append(args, id, rows[j+1], next)
		}
		err = c.redis.Eval(c.ctx, scripts.Advance(), keys, args...).Err()
		if err != nil {
			return err
		}
		if len(rows) < 1+2*c.batchSize || time.Now().After(deadline) {
			return nil
		}
	}
	return nil
}

func (c *clusterShard) scheduleTasks() {
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	var term string
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-c.queue.Draining():
			return
		case <-ticker.C:
			key, token := c.leader.Lease()
			if token == "" || !c.eligible() {
				continue
			}
			if term != token {
				c.registry.Range(func(k, v any) bool { c.pending.Store(k, v); return true })
				term = token
			}
			if err := c.schedule(key, token); err != nil {
				c.logger.Errorf(c.ctx, "schedule: %v", err)
			}
		}
	}
}

func (o *onceShard) scheduleTasks() {
	ticker := time.NewTicker(o.interval)
	defer ticker.Stop()
	for {
		select {
		case <-o.ctx.Done():
			return
		case <-o.queue.Draining():
			return
		case <-ticker.C:
			if o.eligible() && o.leader.IsLeader() {
				o.batchGetTasks()
			}
		}
	}
}
