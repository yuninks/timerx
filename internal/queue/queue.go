// Package queue 实现带领取凭据、续约和故障回收的 Redis 消费队列。
package queue

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/yuninks/timerx/internal/keys"
	"github.com/yuninks/timerx/internal/scripts"
	"github.com/yuninks/timerx/leader"
	"github.com/yuninks/timerx/logger"
)

const (
	OpTimeout         = 5 * time.Second
	queueRecoverBatch = 1000
	queuePopTimeout   = time.Second
)

// Queue 跟踪当前实例的消费凭据及排空进度。
type Queue struct {
	limit time.Duration

	redis                              redis.UniversalClient
	logger                             logger.Logger
	names                              keys.Names
	processingKey                      string
	instanceID                         string
	heartbeatInterval, instanceTimeout time.Duration
	last                               atomic.Int64
	active                             sync.Map
	drainOnce                          sync.Once
	drain                              chan struct{}
	drained                            chan struct{}
	running                            atomic.Int64
}

// New 创建只属于当前实例的消费队列。
func New(r redis.UniversalClient, log logger.Logger, names keys.Names, id string, limit time.Duration) *Queue {
	return &Queue{
		redis: r, logger: log, names: names, instanceID: id, limit: limit,
		processingKey:     names.Processing(id),
		heartbeatInterval: 5 * time.Second, instanceTimeout: 30 * time.Second,
		drain: make(chan struct{}), drained: make(chan struct{}),
	}
}

// Drain 停止领取新任务，允许已领取的回调完成确认。
func (q *Queue) Drain() { q.drainOnce.Do(func() { close(q.drain) }) }

// Draining 在开始排空时关闭，通知调度循环停止投递。
func (q *Queue) Draining() <-chan struct{} { return q.drain }

// Drained 在消费循环和最后一次任务确认结束后关闭。
func (q *Queue) Drained() <-chan struct{} { return q.drained }

func (q *Queue) ProcessingKey() string { return q.processingKey }

// Ack 在锁释放前确认已失效的旧投递，调用者随后返回 Finalized。
func (q *Queue) Ack(ctx context.Context, d Delivery) { q.finish(ctx, d, false) }

func (q *Queue) ReceiptKey() string { return q.names.Receipts(q.instanceID) }

// AckKeys 按收尾脚本的约定返回独立的键列表。
func (q *Queue) AckKeys() []string { return q.names.AckKeys(q.instanceID) }

// Run 维护实例心跳，仅由当前主节点回收失活实例的任务。
func (q *Queue) Run(ctx context.Context, election *leader.Leader) {
	q.heartbeat(ctx)
	t := time.NewTicker(q.heartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			q.heartbeat(ctx)
			q.reconcile(ctx)
			if election.IsLeader() {
				q.recoverDead(ctx, election)
			}
		}
	}
}

func (q *Queue) Ready() bool {
	return time.Since(time.UnixMilli(q.last.Load())) < q.instanceTimeout/2
}

func (q *Queue) heartbeat(ctx context.Context) {
	start := time.Now()
	err := q.redis.Eval(ctx, scripts.Heartbeat(), []string{q.names.Instances}, q.instanceID).Err()
	if err != nil {
		q.logger.Errorf(ctx, "heartbeat: %v", err)
		return
	}
	q.last.Store(start.UnixMilli())
}

func (q *Queue) pop(ctx context.Context) (Delivery, error) {
	raw, err := q.redis.BLMove(ctx, q.names.Ready, q.names.Incoming(q.instanceID), "RIGHT", "LEFT", queuePopTimeout).Result()
	if err != nil {
		return Delivery{}, err
	}
	d := Delivery{ID: uuid.NewString(), Task: raw}
	q.active.Store(d.ID, time.Now())
	// 领取前，恢复流程可能已将暂存的任务放回就绪队列。
	keys := append(q.names.AckKeys(q.instanceID), q.names.Instances, q.names.Incoming(q.instanceID))
	n, err := q.redis.Eval(ctx, scripts.Claim(), keys, raw, d.ID, q.instanceTimeout.Milliseconds(), q.instanceID).Int()
	if err != nil || n == 0 {
		q.active.Delete(d.ID)
		if err == nil {
			err = redis.Nil
		}
		return Delivery{}, err
	}
	return d, nil
}

// 只有持有当前凭据的消费者才能确认任务。
func (q *Queue) finish(ctx context.Context, d Delivery, requeue bool) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), OpTimeout)
	defer cancel()
	err := q.redis.Eval(ctx, scripts.Finish(), q.names.AckKeys(q.instanceID), d.ID, requeue).Err()
	if err != nil {
		q.logger.Errorf(ctx, "finish delivery %s: %v", d.ID, err)
	}
}

// Backoff 在排空或取消时提前结束等待。
func (q *Queue) Backoff(ctx context.Context, delay time.Duration) { sleepCtx(ctx, q.drain, delay) }

func sleepCtx(ctx context.Context, stop <-chan struct{}, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-stop:
		return false
	case <-t.C:
		return true
	}
}

// 滚动升级期间可能暂时缺少回调，超过重投上限后保留到死信队列。
func (q *Queue) unknown(parent context.Context, d Delivery) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), OpTimeout)
	defer cancel()
	keys := append(q.names.AckKeys(q.instanceID), q.names.Unknown(d.Task), q.names.Dead())
	n, err := q.redis.Eval(ctx, scripts.Unknown(), keys, d.ID).Int()
	if err != nil || n >= 10 {
		q.logger.Errorf(ctx, "unknown task %s attempts=%d: %v", d.Task, n, err)
	}
}
