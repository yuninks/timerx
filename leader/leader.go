package leader

// 竞选Leader

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/yuninks/lockx"
	"github.com/yuninks/timerx/logger"
	"github.com/yuninks/timerx/priority"
)

// 领导
// 作用：领导选举，是领导才执行，避免资源浪费
// 依赖：priority

const (
	leaderVerifyInterval = time.Second     // 校验 Leader 锁的间隔
	leaderVerifyTimeout  = 4 * time.Second // 持续无法校验超过该时间视为失去 Leader（小于锁的过期时间）
)

type Leader struct {
	ctx    context.Context
	cancel context.CancelFunc

	token            string
	isLeader         bool            // 是否是领导
	leaderLock       sync.RWMutex    // 领导锁
	leaderUniLockKey string          // 领导唯一锁
	leaderKey        string          // 上报当前的Leader
	leaderResetChan  chan (struct{}) // 快速抢占Leader位置

	redis  redis.UniversalClient // redis
	logger logger.Logger

	priority *priority.Priority // 全局优先级
	wg       sync.WaitGroup

	instanceId string // 实例ID
}

// leader负责选举

func InitLeader(ctx context.Context, ref redis.UniversalClient, keyPrefix string, opts ...Option) (*Leader, error) {

	if ref == nil {
		return nil, errors.New("redis is nil")
	}

	op := newOptions(opts...)

	ctx, cancel := context.WithCancel(ctx)

	l := &Leader{
		ctx:              ctx,
		cancel:           cancel,
		redis:            ref,
		leaderUniLockKey: fmt.Sprintf("timer:{%s}:leader_lock_%s", keyPrefix, op.source),
		leaderKey:        fmt.Sprintf("timer:{%s}:leader_%s", keyPrefix, op.source),
		priority:         op.priority,
		instanceId:       op.instanceId,
		logger:           op.logger,
		leaderResetChan:  make(chan struct{}, 1), // 非阻塞
	}

	l.wg.Add(1)
	go l.leaderElection()

	l.logger.Infof(l.ctx, "InitLeader InstanceId %s lockKey:%s leaderKey:%s", l.instanceId, l.leaderUniLockKey, l.leaderKey)

	return l, nil
}

func (l *Leader) Close() {
	l.cancel()
	l.wg.Wait()
}

// 领导选举
// 领导作用：全局推选一个人计算执行时间&移入队列，避免每个都进行计算浪费资源
func (l *Leader) leaderElection() {
	defer l.wg.Done()

	// 先执行一次
	l.getLeaderLock()

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			l.getLeaderLock()
		case <-l.leaderResetChan:
			l.getLeaderLock()
		case <-l.ctx.Done():
			return
		}
	}
}

// 成为领导
func (l *Leader) getLeaderLock() error {

	// 非当前优先级不用抢leader
	if l.priority != nil && !l.priority.IsLatest(l.ctx) {
		return nil
	}

	ctx, cancel := context.WithCancel(l.ctx)
	defer cancel()

	// 尝试加锁
	lock, err := lockx.NewGlobalLock(ctx, l.redis, l.leaderUniLockKey)
	if err != nil {
		l.logger.Errorf(l.ctx, "getLeaderLock err:%+v", err)
		return err
	}
	if b, err := lock.Lock(); !b || err != nil {
		// 加锁失败 非Leader
		if err != nil {
			l.logger.Errorf(l.ctx, "getLeaderLock lock.Lock err:%+v", err)
		}
		l.leaderLock.Lock()
		l.token = ""
		l.isLeader = false
		l.leaderLock.Unlock()
		return nil
	}
	defer lock.Unlock()

	// 加锁成功
	l.leaderLock.Lock()
	l.token = lock.GetValue()
	l.isLeader = true
	l.leaderLock.Unlock()

	// 上报当前的Leader实例
	l.redis.Set(l.ctx, l.leaderKey, l.instanceId, time.Hour*24)

	l.logger.Infof(l.ctx, "getLeaderLock Instance %s became leader", lock.GetValue())

	go func() {
		if l.priority == nil {
			return
		}
		// 感知我不是Leader的情况
		for {
			select {
			case <-ctx.Done():
				return
			default:
				if !l.priority.IsLatest(l.ctx) {
					cancel()
					return
				}
				time.Sleep(100 * time.Millisecond)
			}
		}
	}()

	// 等待失去 Leader 锁
	// lockx 续期遇到 Redis 错误会停止续期但不会结束 ctx，
	// 这里定期校验锁是否仍由自己持有，避免锁已过期还长期认为自己是 Leader
	l.waitLeaderLost(ctx, lock)

	// 锁已过期，重置leader状态
	l.leaderLock.Lock()
	l.token = ""
	l.isLeader = false
	l.leaderLock.Unlock()

	// 立刻尝试抢锁
	go func() {
		select {
		case l.leaderResetChan <- struct{}{}:
		default:
		}
	}()

	return nil

}

// 阻塞直到失去 Leader 锁
func (l *Leader) waitLeaderLost(ctx context.Context, lock *lockx.GlobalLock) {
	ticker := time.NewTicker(leaderVerifyInterval)
	defer ticker.Stop()

	lastVerified := time.Now()

	for {
		select {
		case <-lock.GetCtx().Done():
			return
		case <-ticker.C:
			val, err := l.redis.Get(ctx, l.leaderUniLockKey).Result()
			if err == nil && val == lock.GetValue() {
				lastVerified = time.Now()
				continue
			}
			if err != nil && !errors.Is(err, redis.Nil) && time.Since(lastVerified) < leaderVerifyTimeout {
				// Redis 暂时异常，锁可能仍然有效
				continue
			}
			l.logger.Errorf(l.ctx, "waitLeaderLost Instance %s lost leader lock err:%v", lock.GetValue(), err)
			return
		}
	}
}

// isCurrentLeader 检查当前实例是否是leader
func (c *Leader) IsLeader() bool {
	c.leaderLock.RLock()
	defer c.leaderLock.RUnlock()
	return c.isLeader
}

// Lease returns the Redis lock key and current term for atomic ownership checks.
func (l *Leader) Lease() (string, string) {
	l.leaderLock.RLock()
	defer l.leaderLock.RUnlock()
	return l.leaderUniLockKey, l.token
}
