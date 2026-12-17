package timerx

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/yuninks/timerx/internal/queue"
)

// lifecycle 串行化启动与停止。排空期间仅关闭领取入口，心跳和续约继续运行。
type lifecycle struct {
	mu       sync.Mutex
	started  bool
	closing  bool
	members  []*shard
	stopOnce sync.Once
	stopped  chan struct{}
}

func newLifecycle() *lifecycle { return &lifecycle{stopped: make(chan struct{})} }

func (l *lifecycle) start(launch func()) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closing {
		return context.Canceled
	}
	if l.started {
		return nil
	}
	// 所有分片完成初始化之后再启动消费，初始化中途失败时禁止再次启动。
	for _, s := range l.members {
		if err := s.join(); err != nil {
			l.beginDrain()
			l.stopDaemons()
			<-l.stopped
			return err
		}
	}
	launch()
	l.started = true
	return nil
}

func (s *shard) launch(schedule func(), process queue.Handler) {
	s.run(schedule)
	s.run(s.cleanExecutionHistory)
	s.run(func() { s.queue.Run(s.ctx, s.leader) })
	s.run(func() { s.queue.Consume(s.ctx, s.maxWorkers, s.eligible, process) })
}

func (s *shard) run(fn func()) {
	s.daemons.Add(1)
	go func() {
		defer s.daemons.Done()
		fn()
	}()
}

func (s *shard) cleanExecutionHistory() {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case now := <-ticker.C:
			if !s.leader.IsLeader() {
				continue
			}
			cutoff := strconv.FormatInt(now.Add(-15*time.Minute).UnixMilli(), 10)
			if err := s.redis.ZRemRangeByScore(s.ctx, s.Keys.History, "0", cutoff).Err(); err != nil {
				s.logger.Errorf(s.ctx, "清理执行记录失败: %v", err)
			}
		}
	}
}

func (l *lifecycle) drain() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.beginDrain()
	return l.started
}

// 调用方持有 mu，防止重复关闭领取入口。
func (l *lifecycle) beginDrain() {
	if !l.closing {
		l.closing = true
		for _, s := range l.members {
			s.queue.Drain()
		}
	}
}

func (l *lifecycle) stop() {
	l.drain()
	l.stopDaemons()
}

func (l *lifecycle) stopDaemons() {
	l.stopOnce.Do(func() {
		go func() {
			defer close(l.stopped)
			for _, s := range l.members {
				if s.priority != nil {
					s.priority.Close()
				}
				if s.leader != nil {
					s.leader.Close()
				}
				if s.heartbeat != nil {
					s.heartbeat.Close()
				}
				s.cancel()
			}
			for _, s := range l.members {
				s.daemons.Wait()
			}
		}()
	})
}

// 所有调用方等待同一组信号。超时后不留下等待永不返回的回调的协程。
func (l *lifecycle) shutdown(ctx context.Context) error {
	if l.drain() {
		for _, s := range l.members {
			select {
			case <-s.queue.Drained():
			case <-ctx.Done():
				for _, member := range l.members {
					member.cancel()
				}
				l.stop()
				return ctx.Err()
			}
		}
	}
	l.stop()
	select {
	case <-l.stopped:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
