package timerx

import (
	"runtime/debug"
	"time"

	"github.com/yuninks/timerx/internal/queue"
	"github.com/yuninks/timerx/internal/scripts"
	"github.com/yuninks/timerx/internal/tasklock"
)

func (c *Cluster) processTask(d queue.Delivery) queue.Result {
	value, ok := c.registry.Load(d.Task)
	if !ok {
		c.queue.Backoff(c.ctx, time.Second)
		return queue.Unknown
	}
	result := c.runTask(d, value.(registeredTask))
	if result == queue.Requeue {
		c.queue.Backoff(c.ctx, time.Second)
	}
	return result
}

func (c *Cluster) runTask(d queue.Delivery, t registeredTask) (result queue.Result) {
	taskID := d.Task
	lock, err := tasklock.Acquire(c.ctx, c.redis, c.options.logger, c.names.LockPrefix+taskID, c.options.timeout, c.options.lockLimit)
	if err != nil {
		c.options.logger.Errorf(c.ctx, "acquire %s: %v", taskID, err)
		return queue.Requeue
	}
	if lock == nil {
		c.options.logger.Infof(c.ctx, "skip overlapping task %s", taskID)
		return queue.Ack
	}
	defer lock.Unlock()
	result = queue.Ack
	begin := time.Now()
	ctx, executeVal := c.executionContext(lock.Context(), taskID, begin)
	// 暂停的消费者恢复时，其他实例可能已经回收凭据。执行业务前再校验锁和凭据。
	n, err := c.redis.Eval(ctx, scripts.Verify(), []string{lock.Key(), c.queue.ReceiptKey(), c.names.History}, lock.Token(), d.ID, begin.UnixMilli(), executeVal).Int()
	if err != nil || n < 0 {
		c.options.logger.Errorf(ctx, "verify delivery %s: %v", d.ID, err)
		return queue.Requeue
	}
	if n == 0 {
		return queue.Ack
	}
	defer func() {
		if err := recover(); err != nil {
			c.options.logger.Errorf(ctx, "doTask timer:回调任务panic err:%+v stack:%s", err, string(debug.Stack()))
		}

		c.options.logger.Infof(ctx, "doTask timer:执行任务耗时:%s %dms", taskID, time.Since(begin).Milliseconds())
	}()

	// 执行任务
	if err := t.Callback(ctx, t.ExtendData); err != nil {
		c.options.logger.Errorf(ctx, "doTask timer:执行任务失败:%s %+v", taskID, err)
	}

	return
}
