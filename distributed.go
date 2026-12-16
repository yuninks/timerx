package timerx

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/yuninks/timerx/logger"
)

func validateID(t OnceTaskType, id string) error {
	if strings.Contains(string(t), "[:]") {
		return errors.New("task type contains reserved separator [:]")
	}
	if id == "" {
		return ErrTaskIdEmpty
	}
	return nil
}

func (o Options) validate(prefix string) error {
	if prefix == "" || o.shards < 1 || o.shards > 1024 || o.interval < time.Millisecond || o.timeout <= 0 || o.lockLimit < time.Millisecond || o.lockLimit < o.timeout || o.location == nil || o.logger == nil {
		return errors.New("invalid distributed timer options: check prefix, shards (1..1024), interval (>=1ms), timeout, lock limit, logger and location")
	}
	return nil
}

func shardPrefix(prefix string, i, n int) string {
	if n == 1 {
		return prefix
	}
	return fmt.Sprintf("%s:shard:%d:%d", prefix, n, i)
}
func shardIndex(id string, n int) int { return int(crc32.ChecksumIEEE([]byte(id)) % uint32(n)) }
func (o *Once) route(t OnceTaskType, id string) *Once {
	if len(o.shards) == 0 {
		return o
	}
	return o.shards[shardIndex(o.buildRedisKey(t, id), len(o.shards))]
}

// Shutdown stops intake on every shard before waiting for callbacks and ACKs.
func shutdown(ctx context.Context, queues []*taskQueue, stop func()) error {
	for _, q := range queues {
		q.drainOnce.Do(func() { close(q.drain) })
	}
	done := make(chan struct{})
	go func() {
		for _, q := range queues {
			<-q.stopped
			q.workers.Wait()
		}
		stop()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		for _, q := range queues {
			q.cancel()
		}
		go stop()
		return ctx.Err()
	}
}

func (q *taskQueue) consume(ctx context.Context, slots chan struct{}, eligible func() bool, process func(delivery)) {
	defer close(q.stopped)
	for {
		select {
		case <-ctx.Done():
			return
		case <-q.drain:
			return
		default:
		}
		if !q.ready() || !eligible() {
			sleepCtx(ctx, q.drain, 200*time.Millisecond)
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-q.drain:
			return
		case slots <- struct{}{}:
		}
		d, err := q.pop(ctx)
		if err != nil {
			<-slots
			if ctx.Err() != nil {
				return
			}
			if err != redis.Nil {
				q.logger.Errorf(ctx, "pop: %v", err)
				sleepCtx(ctx, q.drain, time.Second)
			}
			continue
		}
		select {
		case <-q.drain:
			q.finish(ctx, d, true)
			<-slots
			return
		default:
		}
		if ctx.Err() != nil || !eligible() {
			q.finish(ctx, d, true)
			<-slots
			continue
		}
		q.workers.Add(1)
		go func() {
			defer q.workers.Done()
			defer func() { <-slots }()
			defer q.active.Delete(d.id)
			process(d)
		}()
	}
}

// A callback deadline cancels business work but must not unlock an active
// callback. The independent renewal limit bounds leaks from stuck callbacks.
type taskLock struct {
	key, token string
	ctx        context.Context
	cancel     context.CancelFunc
	stop       context.CancelFunc
	done       chan struct{}
	redis      redis.UniversalClient
	log        logger.Logger
}

const taskTTL = 10 * time.Second

func acquire(parent context.Context, r redis.UniversalClient, log logger.Logger, key string, timeout, limit time.Duration) (*taskLock, error) {
	token := uuid.NewString()
	ok, err := r.SetNX(parent, key, token, min(taskTTL, limit)).Result()
	if !ok || err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	lease, stop := context.WithTimeout(context.WithoutCancel(parent), limit)
	l := &taskLock{key, token, ctx, cancel, stop, make(chan struct{}), r, log}
	context.AfterFunc(ctx, func() {
		if ctx.Err() == context.DeadlineExceeded {
			log.Errorf(ctx, "callback timeout: %s", key)
		}
	})
	go l.renew(lease)
	return l, nil
}
func (l *taskLock) renew(lease context.Context) {
	defer close(l.done)
	defer l.cancel()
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
			n, err := l.redis.Eval(lease, `if redis.call('GET',KEYS[1])==ARGV[1] then return redis.call('PEXPIRE',KEYS[1],ARGV[2]) end return 0`, []string{l.key}, l.token, ttl.Milliseconds()).Int()
			if err != nil || n != 1 {
				l.log.Errorf(l.ctx, "lost task lock %s: %v", l.key, err)
				return
			}
		}
	}
}
func (l *taskLock) unlock() {
	l.stop()
	<-l.done
	ctx, cancel := context.WithTimeout(context.WithoutCancel(l.ctx), queueOpTimeout)
	defer cancel()
	if err := l.redis.Eval(ctx, `if redis.call('GET',KEYS[1])==ARGV[1] then return redis.call('DEL',KEYS[1]) end return 0`, []string{l.key}, l.token).Err(); err != nil {
		l.log.Errorf(ctx, "unlock %s: %v", l.key, err)
	}
}

type lifecycle struct {
	startMu             sync.Mutex
	started, closed     bool
	interval, lockLimit time.Duration
}
