package timerx

// 作者：黄新云

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/robfig/cron/v3"
	"github.com/yuninks/timerx/logger"
)

// Single 在当前进程内调度周期任务。
type Single struct {
	ctx            context.Context
	cancel         context.CancelFunc
	logger         logger.Logger
	location       *time.Location
	nextTime       time.Time
	nextTimeMux    sync.RWMutex
	wg             sync.WaitGroup
	registry       sync.Map      // 按索引保存已注册任务
	timerIndex     int64         // 最后分配的任务索引
	stopChan       chan struct{} // 停止信号
	stopOnce       sync.Once
	registrationMu sync.Mutex    // 保证停止后不会再发布新任务
	hasRun         sync.Map      // 按任务 ID 和计划时间记录执行时间
	timeout        time.Duration // 单次任务超时时间
	cronParser     *cron.Parser  // cron表达式解析器
}

// InitSingle 创建并启动本机定时器。
func InitSingle(ctx context.Context, opts ...Option) *Single {
	op := newOptions(opts...)
	ctx, cancel := context.WithCancel(ctx)

	sin := &Single{
		ctx:        ctx,
		cancel:     cancel,
		logger:     op.logger,
		location:   op.location,
		nextTime:   time.Now(),
		stopChan:   make(chan struct{}),
		timeout:    op.timeout,
		cronParser: op.cronParser,
	}

	sin.startDaemon()

	return sin
}

func (s *Single) startDaemon() {
	s.wg.Add(1)
	go s.timerLoop()

	s.wg.Add(1)
	go s.cleanupLoop()
}

// Stop 停止本机调度循环。
func (s *Single) Stop() {
	s.stopOnce.Do(s.stop)
}

func (s *Single) stop() {
	s.registrationMu.Lock()
	close(s.stopChan)
	s.registrationMu.Unlock()

	if s.cancel != nil {
		s.cancel()
	}

	s.wg.Wait()
	s.logger.Infof(s.ctx, "timer single: stopped")
}

// TaskCount 返回已注册的任务数量。
func (s *Single) TaskCount() int {
	count := 0
	s.registry.Range(func(k, v any) bool {
		count++
		return true
	})
	return count
}

// MaxIndex 返回下一个待分配的索引。
func (s *Single) MaxIndex() int64 {
	return atomic.LoadInt64(&s.timerIndex) + 1
}

// EveryMonth 按月注册任务。
func (s *Single) EveryMonth(
	ctx context.Context, taskID string, day, hour, minute, second int,
	callback func(context.Context, any) error, extendData any,
) (int64, error) {

	jobData := JobData{
		JobType: JobTypeEveryMonth,
		TaskId:  taskID,
		Day:     day,
		Hour:    hour,
		Minute:  minute,
		Second:  second,
	}

	return s.addJob(ctx, jobData, callback, extendData)
}

// EveryWeek 按星期和时刻注册任务。
func (s *Single) EveryWeek(
	ctx context.Context, taskID string, week time.Weekday, hour, minute, second int,
	callback func(context.Context, any) error, extendData any,
) (int64, error) {
	jobData := JobData{
		JobType: JobTypeEveryWeek,
		TaskId:  taskID,
		Weekday: week,
		Hour:    hour,
		Minute:  minute,
		Second:  second,
	}

	return s.addJob(ctx, jobData, callback, extendData)
}

// EveryDay 按每天的指定时刻注册任务。
func (s *Single) EveryDay(
	ctx context.Context, taskID string, hour, minute, second int,
	callback func(context.Context, any) error, extendData any,
) (int64, error) {
	jobData := JobData{
		JobType: JobTypeEveryDay,
		TaskId:  taskID,
		Hour:    hour,
		Minute:  minute,
		Second:  second,
	}

	return s.addJob(ctx, jobData, callback, extendData)
}

// EveryHour 按每小时的指定分秒注册任务。
func (s *Single) EveryHour(
	ctx context.Context, taskID string, minute, second int,
	callback func(context.Context, any) error, extendData any,
) (int64, error) {
	jobData := JobData{
		JobType: JobTypeEveryHour,
		TaskId:  taskID,
		Minute:  minute,
		Second:  second,
	}

	return s.addJob(ctx, jobData, callback, extendData)
}

// EveryMinute 按每分钟的指定秒数注册任务。
func (s *Single) EveryMinute(
	ctx context.Context, taskID string, second int,
	callback func(context.Context, any) error, extendData any,
) (int64, error) {
	jobData := JobData{
		JobType: JobTypeEveryMinute,
		TaskId:  taskID,
		Second:  second,
	}

	return s.addJob(ctx, jobData, callback, extendData)
}

// EverySpace 按固定间隔注册任务。
func (s *Single) EverySpace(
	ctx context.Context, taskID string, spaceTime time.Duration,
	callback func(context.Context, any) error, extendData any,
) (int64, error) {
	if spaceTime < 0 {
		s.logger.Errorf(ctx, "间隔时间不能小于0")
		return 0, ErrIntervalTime
	}

	// 固定时间点为20250101 00:00:00，便于计算下一次执行时间
	zeroTime := time.Date(2025, 1, 1, 0, 0, 0, 0, s.location)

	jobData := JobData{
		JobType:      JobTypeInterval,
		TaskId:       taskID,
		BaseTime:     zeroTime,
		IntervalTime: spaceTime,
	}

	return s.addJob(ctx, jobData, callback, extendData)
}

// Cron 按 Cron 表达式注册任务，可单独指定解析器。
func (s *Single) Cron(
	ctx context.Context, taskID string, cronExpression string,
	callback func(context.Context, any) error, extendData any, opt ...Option,
) (int64, error) {
	// 固定时间点为20250101 00:00:00，便于计算下一次执行时间
	zeroTime := time.Date(2025, 1, 1, 0, 0, 0, 0, s.location)

	options := Options{}
	for _, o := range opt {
		o(&options)
	}
	cronParser := s.cronParser
	if options.cronParser != nil {
		cronParser = options.cronParser
	}

	sche, err := GetCronSche(cronExpression, cronParser)
	if err != nil {
		s.logger.Errorf(ctx, "timer Single Cron cronExpression error:%s", err.Error())
		return 0, err
	}

	jobData := JobData{
		JobType:        JobTypeCron,
		TaskId:         taskID,
		BaseTime:       zeroTime,
		CronExpression: cronExpression,
		CronSchedule:   sche,
	}
	return s.addJob(ctx, jobData, callback, extendData)
}

// 完成参数校验和首次调度时间计算后再发布任务。
func (s *Single) addJob(
	ctx context.Context, jobData JobData,
	call func(context.Context, any) error, extend any,
) (int64, error) {
	if jobData.TaskId == "" {
		s.logger.Errorf(ctx, "任务ID不能为空")
		return 0, ErrTaskIdEmpty
	}
	if jobData.Day < 0 || jobData.Day > 31 {
		s.logger.Errorf(ctx, "每月的天数必须在0-31之间")
		return 0, ErrMonthDay
	}
	if jobData.Hour < 0 || jobData.Hour > 23 {
		s.logger.Errorf(ctx, "小时必须在0-23之间")
		return 0, ErrHour
	}
	if jobData.Minute < 0 || jobData.Minute > 59 {
		s.logger.Errorf(ctx, "分钟必须在0-59之间")
		return 0, ErrMinute
	}
	if jobData.Second < 0 || jobData.Second > 59 {
		s.logger.Errorf(ctx, "秒必须在0-59之间")
		return 0, ErrSecond
	}
	if call == nil {
		s.logger.Errorf(ctx, "回调函数不能为空")
		return 0, ErrCallbackEmpty
	}

	nextTime, err := GetNextTime(time.Now().In(s.location), jobData)
	if err != nil {
		s.logger.Errorf(ctx, "获取下次执行时间失败:%s", err.Error())
		return 0, err
	}

	jobData.NextTime = *nextTime

	s.registrationMu.Lock()
	defer s.registrationMu.Unlock()
	select {
	case <-s.stopChan:
		return 0, ErrSchedulerClosed
	default:
	}
	// 索引在实例内单调递增，删除后不复用。
	index := atomic.AddInt64(&s.timerIndex, 1)

	t := registeredTask{
		Callback:   call,
		running:    make(chan struct{}, 1),
		ExtendData: extend,
		TaskId:     jobData.TaskId,
		JobData:    &jobData,
	}

	s.registry.Store(index, t)

	// 计算下次执行时间(全局)
	s.updateNextTimeIfEarlier(*nextTime)

	return index, nil
}

// 如果更早则更新下次执行时间(全局)
func (s *Single) updateNextTimeIfEarlier(candidate time.Time) {
	s.nextTimeMux.Lock()
	defer s.nextTimeMux.Unlock()

	if candidate.Before(s.nextTime) {
		s.nextTime = candidate
	}
}

// Del 按索引删除任务。
func (s *Single) Del(index int64) {
	s.registry.Delete(index)
}

// DelByTaskId 按任务 ID 删除任务。
func (s *Single) DelByTaskId(taskID string) {
	s.registry.Range(func(k, v any) bool {
		task, ok := v.(registeredTask)
		if ok && task.TaskId == taskID {
			s.registry.Delete(k)
		}
		return true
	})
}
