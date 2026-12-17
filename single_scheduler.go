package timerx

import (
	"context"
	"fmt"
	"runtime/debug"
	"time"

	"github.com/google/uuid"
)

// 定时器主循环
func (s *Single) timerLoop() {
	defer s.wg.Done()

	ticker := time.NewTicker(100 * time.Millisecond) // 提高精度到100ms
	defer ticker.Stop()

	for {
		select {
		case t := <-ticker.C:
			s.nextTimeMux.RLock()
			nextTime := s.nextTime
			s.nextTimeMux.RUnlock()

			if t.Before(nextTime) {
				continue
			}

			s.iterator(s.ctx)

		case <-s.ctx.Done():
			s.logger.Infof(s.ctx, "timer: context cancelled, stopping timer loop")
			return
		case <-s.stopChan:
			s.logger.Infof(s.ctx, "timer: received stop signal, stopping timer loop")
			return
		}
	}
}

// 清理循环
func (s *Single) cleanupLoop() {
	defer s.wg.Done()

	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			now := time.Now()
			cleanupTime := now.Add(-2 * time.Minute) // 清理2分钟前的记录

			s.hasRun.Range(func(k, v any) bool {
				t, ok := v.(time.Time)
				if !ok || t.Before(cleanupTime) {
					s.hasRun.Delete(k)
				}
				return true
			})

		case <-s.ctx.Done():
			s.logger.Infof(s.ctx, "timer: context cancelled, stopping cleanup loop")
			return
		case <-s.stopChan:
			s.logger.Infof(s.ctx, "timer: received stop signal, stopping cleanup loop")
			return
		}
	}
}

// 迭代定时器列表
func (s *Single) iterator(ctx context.Context) {
	// 当前时间
	nowTime := time.Now().In(s.location)

	// 默认5秒后（如果没有值就暂停进来5秒）
	newNextTime := nowTime.Add(time.Second * 5)

	// 遍历期间新增的任务等遍历结束后再更新全局下次执行时间，避免被覆盖
	s.nextTimeMux.Lock()
	defer s.nextTimeMux.Unlock()

	s.registry.Range(func(k, v any) bool {
		task, ok := v.(registeredTask)
		if !ok {
			s.logger.Errorf(ctx, "timer: 类型断言失败，跳过该任务")
			s.registry.Delete(k)
			return true
		}

		if task.JobData.NextTime.Before(nowTime) || task.JobData.NextTime.Equal(nowTime) {
			originTime := task.JobData.NextTime

			// 计算下次执行时间
			nextTime, err := GetNextTime(nowTime, *task.JobData)
			if err != nil {
				s.logger.Errorf(ctx, "timer: 计算下次执行时间失败:%s", err.Error())
				return true
			}
			// 更新下次执行时间
			task.JobData.NextTime = *nextTime

			go s.executeTask(ctx, task, originTime)

		}

		// 未到期的任务也要参与计算，否则会等到默认的5秒后才被检查
		if task.JobData.NextTime.Before(newNextTime) {
			newNextTime = task.JobData.NextTime
		}

		return true

	})

	s.nextTime = newNextTime
}

// 执行任务
func (s *Single) executeTask(ctx context.Context, timer registeredTask, originTime time.Time) {
	// 创建带追踪ID的上下文

	u, err := uuid.NewV7()
	if err != nil {
		s.logger.Errorf(ctx, "Single executeTask uuid.NewV7 err:%v, using fallback", err)
		u = uuid.New()
	}

	traceCtx := withTraceID(ctx, u.String())
	s.logger.Infof(traceCtx, "timer Single begin taskId:%s originTime:%d", timer.TaskId, originTime.UnixMilli())
	traceCtx, cancel := context.WithTimeout(traceCtx, s.timeout) // 设置执行超时
	defer cancel()

	select {
	case timer.running <- struct{}{}:
		defer func() {
			select {
			case <-timer.running:
			default:
			}
		}()

		// 执行回调
		begin := time.Now()
		if err := s.doTask(traceCtx, timer, originTime); err != nil {
			s.logger.Errorf(traceCtx, "timer: 任务执行失败: %s", err.Error())
		}
		s.logger.Infof(traceCtx, "timer Single end taskId:%s originTime:%d cost:%dms", timer.TaskId, originTime.UnixMilli(), time.Since(begin).Milliseconds())
	case <-traceCtx.Done():
		s.logger.Errorf(traceCtx, "timer: 任务执行超时: %s", timer.TaskId)
	default:
		// 任务正在执行中，跳过本次
		s.logger.Infof(traceCtx, "timer: 任务正在执行中，跳过本次 %s", timer.TaskId)
	}
}

func (s *Single) doTask(ctx context.Context, task registeredTask, originTime time.Time) error {
	// 检查任务是否已执行
	taskKey := fmt.Sprintf("%s:%d", task.TaskId, originTime.UnixMilli())
	if _, loaded := s.hasRun.LoadOrStore(taskKey, time.Now()); loaded {
		s.logger.Errorf(ctx, "timer: 任务已执行，跳过本次执行 %s", task.TaskId)
		return ErrTaskExecuted
	}

	defer func() {
		if err := recover(); err != nil {
			s.logger.Errorf(ctx, "timer Single call panic err:%+v stack:%s", err, string(debug.Stack()))
		}
	}()

	err := task.Callback(ctx, task.ExtendData)
	if err != nil {
		s.logger.Errorf(ctx, "timer Single call back %s, err: %v", task.TaskId, err)
		return err
	}

	return nil
}
