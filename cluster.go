package timerx

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/yuninks/timerx/internal/keys"
)

// Cluster 保存周期任务的配置并按任务 ID 路由到分片。
type Cluster struct {
	options Options
	shards  []*clusterShard
	life    *lifecycle
}

type clusterShard struct {
	*shard
	registry sync.Map // 任务 ID 到本机注册的回调
	pending  sync.Map // 等待写入调度计划的任务
}

// InitCluster 创建并立即启动调度器。需要先注册再消费时使用 NewCluster。
func InitCluster(ctx context.Context, client redis.UniversalClient, keyPrefix string, opts ...Option) (*Cluster, error) {
	c, err := NewCluster(ctx, client, keyPrefix, opts...)
	if err != nil {
		return nil, err
	}
	if err = c.Start(); err != nil {
		return nil, err
	}
	return c, nil
}

// NewCluster 创建尚未参与选主和消费的调度器。
func NewCluster(ctx context.Context, client redis.UniversalClient, keyPrefix string, opts ...Option) (*Cluster, error) {
	cfg, err := distributedOptions(keyPrefix, opts)
	if err != nil {
		return nil, err
	}
	if client == nil {
		return nil, errors.New("redis is nil")
	}
	c := &Cluster{options: cfg, life: newLifecycle()}
	for i := range cfg.shards {
		part := newShard(ctx, client, "cluster", keys.ShardPrefix(keyPrefix, i, cfg.shards), cfg)
		c.shards = append(c.shards, &clusterShard{shard: part})
		c.life.members = append(c.life.members, part)
	}
	return c, nil
}

// Start 在本机注册完成后启动全部分片。重复启动已运行的调度器没有副作用。
func (c *Cluster) Start() error {
	return c.life.start(func() {
		for _, s := range c.shards {
			s.launch(s.scheduleTasks, s.processTask)
		}
	})
}

// Stop 停止后台协程并取消回调，不等待业务返回。
func (c *Cluster) Stop() {
	if c.life == nil {
		return
	}
	c.life.stop()
	<-c.life.stopped
}

// Shutdown 停止接收任务，等待回调和确认结束。超过期限后取消业务上下文。
func (c *Cluster) Shutdown(ctx context.Context) error { return c.life.shutdown(ctx) }

// EveryMonth 按月注册任务。
func (c *Cluster) EveryMonth(
	ctx context.Context, taskID string, day, hour, minute, second int,
	callback func(context.Context, any) error, extendData any,
) error {
	jobData := JobData{
		JobType: JobTypeEveryMonth,
		TaskId:  taskID,
		Day:     day,
		Hour:    hour,
		Minute:  minute,
		Second:  second,
	}

	return c.addJob(ctx, jobData, callback, extendData)
}

// EveryWeek 按星期和时刻注册任务。
func (c *Cluster) EveryWeek(
	ctx context.Context, taskID string, week time.Weekday, hour, minute, second int,
	callback func(context.Context, any) error, extendData any,
) error {
	jobData := JobData{
		JobType: JobTypeEveryWeek,
		TaskId:  taskID,
		Weekday: week,
		Hour:    hour,
		Minute:  minute,
		Second:  second,
	}

	return c.addJob(ctx, jobData, callback, extendData)
}

// EveryDay 按每天的指定时刻注册任务。
func (c *Cluster) EveryDay(
	ctx context.Context, taskID string, hour, minute, second int,
	callback func(context.Context, any) error, extendData any,
) error {
	jobData := JobData{
		JobType: JobTypeEveryDay,
		TaskId:  taskID,
		Hour:    hour,
		Minute:  minute,
		Second:  second,
	}

	return c.addJob(ctx, jobData, callback, extendData)
}

// EveryHour 按每小时的指定分秒注册任务。
func (c *Cluster) EveryHour(
	ctx context.Context, taskID string, minute, second int,
	callback func(context.Context, any) error, extendData any,
) error {
	jobData := JobData{
		JobType: JobTypeEveryHour,
		TaskId:  taskID,
		Minute:  minute,
		Second:  second,
	}

	return c.addJob(ctx, jobData, callback, extendData)
}

// EveryMinute 按每分钟的指定秒数注册任务。
func (c *Cluster) EveryMinute(
	ctx context.Context, taskID string, second int,
	callback func(context.Context, any) error, extendData any,
) error {
	jobData := JobData{
		JobType: JobTypeEveryMinute,
		TaskId:  taskID,
		Second:  second,
	}

	return c.addJob(ctx, jobData, callback, extendData)
}

// EverySpace 按固定间隔注册任务。
func (c *Cluster) EverySpace(
	ctx context.Context, taskID string, spaceTime time.Duration,
	callback func(context.Context, any) error, extendData any,
) error {
	if spaceTime < c.options.interval || spaceTime%time.Millisecond != 0 {
		return ErrIntervalTime
	}
	zeroTime := time.Date(2025, 1, 1, 0, 0, 0, 0, c.options.location)

	jobData := JobData{
		JobType:      JobTypeInterval,
		TaskId:       taskID,
		BaseTime:     zeroTime,
		IntervalTime: spaceTime,
	}

	return c.addJob(ctx, jobData, callback, extendData)
}

// Cron 按 Cron 表达式注册任务，可单独指定解析器。
func (c *Cluster) Cron(
	ctx context.Context, taskID string, cronExpression string,
	callback func(context.Context, any) error, extendData any, opt ...Option,
) error {
	// 固定时间点为20250101 00:00:00，便于计算下一次执行时间
	zeroTime := time.Date(2025, 1, 1, 0, 0, 0, 0, c.options.location)

	options := newEmptyOptions(opt...)
	cronParser := c.options.cronParser
	if options.cronParser != nil {
		cronParser = options.cronParser
	}

	sche, err := GetCronSche(cronExpression, cronParser)
	if err != nil {
		c.options.logger.Errorf(ctx, "Cron cronExpression error:%s", err.Error())
		return err
	}

	jobData := JobData{
		JobType:        JobTypeCron,
		TaskId:         taskID,
		BaseTime:       zeroTime,
		CronExpression: cronExpression,
		CronSchedule:   sche,
	}

	return c.addJob(ctx, jobData, callback, extendData)
}

// 统一添加任务
func (c *Cluster) addJob(
	ctx context.Context, jobData JobData,
	callback func(context.Context, any) error, extendData any,
) error {
	if jobData.TaskId == "" {
		return ErrTaskIdEmpty
	}
	if callback == nil {
		return ErrCallbackEmpty
	}
	part := c.shards[keys.ShardIndex(jobData.TaskId, len(c.shards))]
	_, err := GetNextTime(time.Now().In(c.options.location), jobData)
	if err != nil {
		c.options.logger.Errorf(ctx, "Cluster addJob GetNextTime err:%s", err.Error())
		return err
	}

	t := registeredTask{
		Callback:   callback,
		ExtendData: extendData,
		TaskId:     jobData.TaskId,
		JobData:    &jobData,
	}

	if _, loaded := part.registry.LoadOrStore(jobData.TaskId, t); loaded {
		return ErrTaskIdExists
	}
	part.pending.Store(jobData.TaskId, t)

	c.options.logger.Infof(ctx, "Cluster addJob taskId:%s", jobData.TaskId)

	return nil
}
