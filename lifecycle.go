package timerx

import (
	"context"
	"strconv"
	"time"

	"github.com/yuninks/timerx/internal/queue"
)

// start 与关闭操作互斥。只有选主和心跳初始化完成后才允许领取任务。
func (s *scheduler) start(schedule func(), process queue.Handler) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return ErrSchedulerClosed
	}
	if s.started {
		return nil
	}
	if err := s.join(); err != nil {
		s.closing = true
		s.stopDaemons()
		<-s.stopped
		return err
	}
	s.run(schedule)
	s.run(s.cleanExecutionHistory)
	s.run(func() { s.queue.Run(s.ctx, s.leader) })
	s.run(func() { s.queue.Consume(s.ctx, s.options.maxWorkers, s.eligible, process) })
	s.started = true
	return nil
}

func (s *scheduler) run(fn func()) {
	s.daemons.Add(1)
	go func() {
		defer s.daemons.Done()
		fn()
	}()
}

func (s *scheduler) cleanExecutionHistory() {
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
			if err := s.redis.ZRemRangeByScore(s.ctx, s.names.History, "0", cutoff).Err(); err != nil {
				s.options.logger.Errorf(s.ctx, "清理执行记录失败: %v", err)
			}
		}
	}
}

// 停止新任务进入，保留心跳和续约，直到在途回调完成收尾。
func (s *scheduler) beginDrain() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closing = true
	s.queue.Drain()
	return s.started
}

func (s *scheduler) stopDaemons() {
	s.stopOnce.Do(func() {
		go func() {
			defer close(s.stopped)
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
			s.daemons.Wait()
		}()
	})
}

func (s *scheduler) stop() {
	if s == nil {
		return
	}
	s.beginDrain()
	s.stopDaemons()
	<-s.stopped
}

func (s *scheduler) shutdown(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if s.beginDrain() {
		select {
		case <-s.queue.Drained():
		case <-ctx.Done():
			s.cancel()
			s.stopDaemons()
			return ctx.Err()
		}
	}
	s.stopDaemons()
	select {
	case <-s.stopped:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
