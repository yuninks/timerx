// Package tasklock 管理分布式任务锁、续约和业务取消信号。
package tasklock

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/yuninks/timerx/internal/scripts"
	"github.com/yuninks/timerx/logger"
)

// 回调超时只取消业务上下文。续约独立运行到回调退出、丢锁或达到最长期限。
type Lock struct {
	key, token     string
	ctx            context.Context
	cancelCallback context.CancelFunc
	cancelRenewal  context.CancelFunc
	done           chan struct{}
	redis          redis.UniversalClient
	log            logger.Logger
}

const taskTTL = 10 * time.Second

// Acquire 竞争任务锁，未抢到时返回 nil, nil。
func Acquire(parent context.Context, r redis.UniversalClient, log logger.Logger, key string, timeout, limit time.Duration) (*Lock, error) {
	token := uuid.NewString()
	ok, err := r.SetNX(parent, key, token, min(taskTTL, limit)).Result()
	if !ok || err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	lease, stop := context.WithTimeout(context.WithoutCancel(parent), limit)
	l := &Lock{
		key: key, token: token, ctx: ctx, cancelCallback: cancel, cancelRenewal: stop,
		done: make(chan struct{}), redis: r, log: log,
	}
	context.AfterFunc(ctx, func() {
		if ctx.Err() == context.DeadlineExceeded {
			log.Errorf(ctx, "callback timeout: %s", key)
		}
	})
	go l.renew(lease)
	return l, nil
}

func (l *Lock) renew(lease context.Context) {
	defer close(l.done)
	defer l.cancelCallback()
	tick := time.NewTicker(taskTTL / 3)
	defer tick.Stop()
	end, _ := lease.Deadline()
	for {
		select {
		case <-lease.Done():
			if lease.Err() == context.DeadlineExceeded {
				l.log.Errorf(l.ctx, "task lock limit reached: %s", l.key)
			}
			return
		case <-tick.C:
			ttl := min(taskTTL, time.Until(end))
			if ttl < time.Millisecond {
				return
			}
			n, err := l.redis.Eval(lease, scripts.Renew(), []string{l.key}, l.token, ttl.Milliseconds()).Int()
			if err != nil || n != 1 {
				l.log.Errorf(l.ctx, "lost task lock %s: %v", l.key, err)
				return
			}
		}
	}
}

// Unlock 等待续约退出后按令牌释放锁。
func (l *Lock) Unlock() {
	l.cancelRenewal()
	<-l.done
	ctx, cancel := context.WithTimeout(context.WithoutCancel(l.ctx), 5*time.Second)
	defer cancel()
	if err := l.redis.Eval(ctx, scripts.Unlock(), []string{l.key}, l.token).Err(); err != nil {
		l.log.Errorf(ctx, "unlock %s: %v", l.key, err)
	}
}

// Context 在超时、丢锁或父上下文结束时取消。
func (l *Lock) Context() context.Context { return l.ctx }

// Key 和 Token 供业务脚本在提交时验证锁的所有权。
func (l *Lock) Key() string   { return l.key }
func (l *Lock) Token() string { return l.token }
