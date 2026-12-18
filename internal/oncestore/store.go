// Package oncestore 管理一次性任务的版本、持久化、重试和原子确认。
package oncestore

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/yuninks/lockx"
	"github.com/yuninks/timerx/internal/keys"
	"github.com/yuninks/timerx/internal/queue"
	"github.com/yuninks/timerx/internal/scripts"
	"github.com/yuninks/timerx/logger"
)

// Store 负责一个业务前缀下的任务数据与计划。收尾时同时确认消费凭据。
type Store struct {
	redis  redis.UniversalClient
	names  keys.Names
	queue  *queue.Queue
	log    logger.Logger
	policy Policy
}

// Policy 沿用调度器配置的超时时间和重试上限。
type Policy struct {
	Timeout    time.Duration
	MaxRetries int
	PanicRetry bool
}

// New 将任务数据与同一前缀的消费队列绑定。
func New(r redis.UniversalClient, names keys.Names, q *queue.Queue, log logger.Logger, policy Policy) *Store {
	return &Store{redis: r, names: names, queue: q, log: log, policy: policy}
}

// Write 在接触 Redis 前完成校验和编码，只有 Create 需要与回调竞争锁。
func (o *Store) Write(ctx context.Context, mode Mode, kind Kind, member string, times []time.Time, data any, count int) error {
	args, err := prepareSave(kind, member, times, data, count)
	if err != nil {
		return err
	}
	if mode == Create {
		return o.create(ctx, args)
	}
	return o.execSave(ctx, mode, args)
}

// 原子地写入任务数据和执行时间
func (o *Store) execSave(ctx context.Context, mode Mode, args *saveArgs) error {
	dataKey := o.names.DataPrefix + args.redisKey
	saved, err := o.redis.Eval(
		ctx,
		scripts.Save(),
		[]string{dataKey, o.names.Schedule},
		string(mode),
		args.data,
		args.expire.Milliseconds(),
		args.nextTime.UnixMilli(),
		args.redisKey,
	).Int64()
	if err != nil {
		return err
	}
	if saved == 0 {
		return ErrTaskExists
	}

	return nil
}

// 创建与回调共用同一把锁。即使任务已进入就绪队列，数据仍存在时也不允许覆盖。
func (o *Store) create(ctx context.Context, args *saveArgs) error {
	lock, err := lockx.NewGlobalLock(ctx, o.redis, o.names.LockPrefix+args.redisKey)
	if err != nil {
		return err
	}
	acquired, err := lock.Lock()
	if err != nil && !errors.Is(err, redis.Nil) {
		return err
	}
	if !acquired {
		return ErrTaskExists
	}
	defer lock.Unlock()
	return o.execSave(ctx, Create, args)
}

func (o *Store) Delete(ctx context.Context, key string) error {
	pipe := o.redis.TxPipeline()
	pipe.Del(ctx, o.names.DataPrefix+key)
	pipe.ZRem(ctx, o.names.Schedule, key)
	_, err := pipe.Exec(ctx)
	return err
}

func (o *Store) Get(ctx context.Context, key string) (any, error) {
	raw, err := o.redis.Get(ctx, o.names.DataPrefix+key).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var data payload
	if err = json.Unmarshal(raw, &data); err != nil {
		return nil, err
	}
	return data.Data, nil
}
