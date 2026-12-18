package timerx

import (
	"context"
	"errors"
	"runtime/debug"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/yuninks/timerx/internal/keys"
	"github.com/yuninks/timerx/internal/oncestore"
	"github.com/yuninks/timerx/internal/queue"
	"github.com/yuninks/timerx/internal/tasklock"
)

func (o *Once) processTask(d queue.Delivery) queue.Result {
	result := o.runTask(d)
	if result == queue.Requeue {
		o.queue.Backoff(o.ctx, time.Second)
	}
	return result
}

func (o *Once) runTask(d queue.Delivery) (result queue.Result) {
	taskType, taskID, err := keys.ParseTask(d.Task)
	if err != nil {
		o.options.logger.Errorf(o.ctx, "无法解析任务: %v", err)
		return queue.Unknown
	}
	lock, err := tasklock.Acquire(o.ctx, o.redis, o.options.logger, o.names.LockPrefix+d.Task, o.options.timeout, o.options.lockLimit)
	if err != nil {
		o.options.logger.Errorf(o.ctx, "获取任务锁失败 task_id=%s: %v", taskID, err)
		return queue.Requeue
	}
	if lock == nil {
		return queue.Requeue
	}
	defer lock.Unlock()

	started := time.Now()
	ctx, record := o.executionContext(lock.Context(), d.Task, started)
	if err = o.redis.ZAdd(ctx, o.names.History, redis.Z{Score: float64(started.UnixMilli()), Member: record}).Err(); err != nil {
		o.options.logger.Errorf(ctx, "写入执行记录失败: %v", err)
	}
	defer func() {
		if v := recover(); v != nil {
			o.options.logger.Errorf(ctx, "处理任务异常 task_id=%s: %v %s", taskID, v, debug.Stack())
			result = queue.Requeue
		}
	}()

	execution, err := o.store.Load(ctx, d, lock)
	if errors.Is(err, redis.Nil) {
		// 旧投递对应的任务已完成、被删除或重新排期，仅释放当前凭据。
		o.queue.Ack(ctx, d)
		return queue.Finalized
	}
	if err != nil {
		o.options.logger.Errorf(ctx, "加载任务失败 task_id=%s: %v", taskID, err)
		return queue.Requeue
	}

	var response *OnceWorkerResp
	var panicked bool
	if execution.Valid() {
		response, panicked = o.callWorker(ctx, OnceTaskType(taskType), taskID, execution.Data())
	}
	return o.store.Finalize(ctx, execution, (*oncestore.Response)(response), panicked)
}

func (o *Once) callWorker(ctx context.Context, t OnceTaskType, id string, data any) (resp *OnceWorkerResp, panicked bool) {
	defer func() {
		if v := recover(); v != nil {
			o.options.logger.Errorf(ctx, "worker panic %s: %v stack:%s", id, v, debug.Stack())
			panicked = true
		}
	}()
	return o.worker.Worker(ctx, t, id, data), false
}
