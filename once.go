package timerx

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/yuninks/timerx/internal/keys"
	"github.com/yuninks/timerx/internal/oncestore"
)

// Once 在同一队列中按任务类型和 ID 管理一次性任务。
type Once struct {
	*scheduler
	worker Callback
	store  *oncestore.Store
}

// OnceWorkerResp 控制回调结束后的重试。列表任务使用下一个计划时间，忽略 DelayTime。
type OnceWorkerResp struct {
	Retry      bool
	DelayTime  time.Duration
	AttachData any // 非空时替换下一次执行的附加数据
}

// OnceTaskType 区分不同业务的任务。类型不能包含保留分隔符 [:]。
type OnceTaskType string

// Callback 由业务方实现。实例故障可能导致重复投递，回调应保证幂等。
type Callback interface {
	// Worker 返回 nil 或 Retry=false 表示任务完成。
	Worker(ctx context.Context, taskType OnceTaskType, taskID string, attachData any) *OnceWorkerResp
}

// InitOnce 创建一次性调度器。启用 WithAllowNilFunc 后可传 nil 创建仅投递的实例。
func InitOnce(ctx context.Context, client redis.UniversalClient, keyPrefix string, worker Callback, opts ...Option) (*Once, error) {
	cfg, err := distributedOptions(keyPrefix, opts)
	if err != nil {
		return nil, err
	}
	if client == nil {
		return nil, errors.New("redis client is nil")
	}
	if worker == nil && !cfg.allowNilFunc {
		return nil, errors.New("worker callback is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	scheduler := newScheduler(ctx, client, "once", keyPrefix, cfg)
	policy := oncestore.Policy{Timeout: cfg.timeout, MaxRetries: cfg.maxRunCount, PanicRetry: cfg.panicRetry}
	o := &Once{scheduler: scheduler, worker: worker, store: oncestore.New(client, scheduler.names, scheduler.queue, cfg.logger, policy)}
	if worker == nil {
		return o, nil
	}
	err = o.start(o.runScheduler, o.processTask)
	if err != nil {
		return nil, err
	}
	return o, nil
}

// Close 停止后台协程并取消回调，不等待业务返回。
func (o *Once) Close() { o.stop() }

// Shutdown 停止领取并等待业务回调及确认结束。
func (o *Once) Shutdown(ctx context.Context) error { return o.shutdown(ctx) }

// 仅在检查关闭状态时持锁，用户编码器和 Redis 请求都在锁外执行。
func (o *Once) taskKey(taskType OnceTaskType, taskID string) (string, error) {
	o.mu.Lock()
	closed := o.closing
	o.mu.Unlock()
	if closed {
		return "", ErrSchedulerClosed
	}
	if strings.Contains(string(taskType), keys.Separator) {
		return "", errors.New("task type contains reserved separator [:]")
	}
	if taskID == "" {
		return "", ErrTaskIdEmpty
	}
	return keys.Task(string(taskType), taskID), nil
}

// Save 按延迟时间保存任务，覆盖已有计划。
func (o *Once) Save(ctx context.Context, taskType OnceTaskType, taskID string, delayTime time.Duration, attachData any) error {
	return o.SaveByTime(ctx, taskType, taskID, time.Now().Add(max(delayTime, 0)), attachData)
}

// SaveByTime 按指定时间保存任务，覆盖已有计划。
func (o *Once) SaveByTime(ctx context.Context, taskType OnceTaskType, taskID string, executeTime time.Time, attachData any) error {
	return o.write(ctx, oncestore.Overwrite, oncestore.Once, taskType, taskID, []time.Time{executeTime}, attachData, 0)
}

// SaveByList 覆盖时间列表，runCount 指定从零开始的执行位置。
func (o *Once) SaveByList(ctx context.Context, taskType OnceTaskType, taskID string, executeTimes []time.Time, attachData any, runCount int) error {
	return o.write(ctx, oncestore.Overwrite, oncestore.List, taskType, taskID, executeTimes, attachData, runCount)
}

// Create 按延迟时间创建任务，已有任务不会被覆盖。
func (o *Once) Create(ctx context.Context, taskType OnceTaskType, taskID string, delayTime time.Duration, attachData any) error {
	return o.CreateByTime(ctx, taskType, taskID, time.Now().Add(max(delayTime, 0)), attachData)
}

// CreateByTime 按指定时间创建任务，已有任务不会被覆盖。
func (o *Once) CreateByTime(ctx context.Context, taskType OnceTaskType, taskID string, executeTime time.Time, attachData any) error {
	return o.write(ctx, oncestore.Create, oncestore.Once, taskType, taskID, []time.Time{executeTime}, attachData, 0)
}

// CreateByList 创建包含多个计划时间的任务，已有任务不会被覆盖。
func (o *Once) CreateByList(ctx context.Context, taskType OnceTaskType, taskID string, taskTimes []time.Time, attachData any) error {
	return o.write(ctx, oncestore.Create, oncestore.List, taskType, taskID, taskTimes, attachData, 0)
}

// write 统一校验和编码。仅创建操作需要与回调互斥。
func (o *Once) write(
	ctx context.Context, mode oncestore.Mode, kind oncestore.Kind, taskType OnceTaskType, taskID string,
	times []time.Time, data any, runCount int,
) error {
	member, err := o.taskKey(taskType, taskID)
	if err != nil {
		return err
	}
	return o.store.Write(ctx, mode, kind, member, times, data, runCount)
}

// Delete 撤销计划并删除数据，已开始执行的回调不会被强制终止。
func (o *Once) Delete(taskType OnceTaskType, taskID string) error {
	member, err := o.taskKey(taskType, taskID)
	if err != nil {
		return err
	}
	return o.store.Delete(o.ctx, member)
}

// Get 返回任务附加数据。任务不存在时返回 nil, nil。
func (o *Once) Get(taskType OnceTaskType, taskID string) (any, error) {
	member, err := o.taskKey(taskType, taskID)
	if err != nil {
		return nil, err
	}
	return o.store.Get(o.ctx, member)
}
