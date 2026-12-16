package timerx

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/robfig/cron/v3"

	"github.com/yuninks/timerx/heartbeat"
	"github.com/yuninks/timerx/leader"
	"github.com/yuninks/timerx/logger"
	"github.com/yuninks/timerx/priority"
)

// 功能描述

// 这是基于Redis的定时任务调度器，能够有效的在服务集群里面调度任务，避免了单点压力过高或单点故障问题
// 由于所有的服务代码是一致的，也就是一个定时任务将在所有的服务都有注册，具体调度到哪个服务运行看调度结果

type Cluster struct {
	lifecycle
	shards  []*Cluster
	options Options
	pending sync.Map

	ctx       context.Context       // context
	cancel    context.CancelFunc    // 取消函数
	redis     redis.UniversalClient // redis
	timeout   time.Duration         // job执行超时时间
	logger    logger.Logger         // 日志
	keyPrefix string                // key前缀
	location  *time.Location        // 根据时区计算的时间

	lockKey        string // 全局计算的key
	zsetKey        string // 有序集合的key
	listKey        string // 可执行的任务列表的key
	executeInfoKey string // 执行情况的key

	wg         sync.WaitGroup // 等待组
	workerList sync.Map       // 注册的任务列表
	stopChan   chan struct{}  //
	stopOnce   sync.Once      //
	instanceId string         // 实例ID
	queue      *taskQueue     // 就绪队列

	priority    *priority.Priority // 全局优先级
	usePriority bool               // 是否使用优先级

	leader     *leader.Leader       // Leader
	heartbeat  *heartbeat.HeartBeat // 心跳
	cronParser *cron.Parser         // cron表达式解析器
	batchSize  int                  // 批量获取任务的数量
	workerChan chan struct{}        // worker
}

// 初始化定时器
// 全局只需要初始化一次
func InitCluster(ctx context.Context, red redis.UniversalClient, keyPrefix string, opts ...Option) (*Cluster, error) {
	root, err := NewCluster(ctx, red, keyPrefix, opts...)
	if err != nil {
		return nil, err
	}
	if err = root.Start(); err != nil {
		root.Stop()
		return nil, err
	}
	return root, nil
}

// NewCluster prepares a scheduler without starting election or consumption.
func NewCluster(ctx context.Context, red redis.UniversalClient, keyPrefix string, opts ...Option) (*Cluster, error) {
	op := newOptions(opts...)
	if err := op.validate(keyPrefix); err != nil {
		return nil, err
	}
	if op.priorityType == priorityTypeVersion {
		if _, err := priority.PriorityByVersion(op.priorityVersion); err != nil {
			return nil, err
		}
	}
	var shards []*Cluster
	for i := 0; i < op.shards; i++ {
		item, err := newClusterShard(ctx, red, shardPrefix(keyPrefix, i, op.shards), op)
		if err != nil {
			for _, v := range shards {
				v.stopOnce.Do(v.stop)
			}
			return nil, err
		}
		shards = append(shards, item)
	}
	shards[0].shards = shards
	return shards[0], nil
}

func newClusterShard(ctx context.Context, red redis.UniversalClient, keyPrefix string, op Options) (*Cluster, error) {

	if red == nil {
		return nil, errors.New("redis is nil")
	}

	ctx, cancel := context.WithCancel(ctx)

	// 清理 keyPrefix 中的 {} 字符，避免破坏 Redis Cluster hash tag
	keyPrefix = sanitizeKeyPrefix(keyPrefix)

	U, err := uuid.NewV7()
	if err != nil {
		op.logger.Errorf(ctx, "InitCluster uuid.NewV7 err:%v, using fallback", err)
		U = uuid.New()
	}

	clu := &Cluster{
		lifecycle:      lifecycle{interval: op.interval, lockLimit: op.lockLimit},
		options:        op,
		ctx:            ctx,
		cancel:         cancel,
		redis:          red,
		timeout:        op.timeout,
		logger:         op.logger,
		keyPrefix:      keyPrefix,
		location:       op.location,
		lockKey:        fmt.Sprintf("timer:{%s}:cluster_lock", keyPrefix),
		zsetKey:        fmt.Sprintf("timer:{%s}:cluster_zset", keyPrefix),
		listKey:        fmt.Sprintf("timer:{%s}:cluster_list", keyPrefix),
		executeInfoKey: fmt.Sprintf("timer:{%s}:cluster_execinfo", keyPrefix),
		usePriority:    false,
		stopChan:       make(chan struct{}),
		instanceId:     U.String(),
		cronParser:     op.cronParser,
		batchSize:      op.batchSize,
		workerChan:     make(chan struct{}, op.maxWorkers),
	}

	clu.queue = newTaskQueue(
		red,
		clu.logger,
		clu.listKey,
		fmt.Sprintf("timer:{%s}:cluster_instances", keyPrefix),
		fmt.Sprintf("timer:{%s}:cluster_processing:", keyPrefix),
		clu.instanceId,
	)
	clu.queue.cancel = cancel
	clu.queue.limit = op.lockLimit

	return clu, nil
}

// Start starts each shard once, after local callbacks have been registered.
func (c *Cluster) Start() error {
	for _, v := range c.shards {
		if err := v.start(); err != nil {
			c.Stop()
			return err
		}
	}
	return nil
}
func (clu *Cluster) start() error {
	clu.startMu.Lock()
	defer clu.startMu.Unlock()
	if clu.closed {
		return context.Canceled
	}
	if clu.started {
		return nil
	}
	if err := clu.ctx.Err(); err != nil {
		return err
	}

	ctx, red, op := clu.ctx, clu.redis, clu.options
	// 初始化优先级

	if op.priorityType != priorityTypeNone {

		clu.usePriority = true

		if op.priorityType == priorityTypeVersion {
			pVal, err := priority.PriorityByVersion(op.priorityVersion)
			if err != nil {
				clu.logger.Errorf(ctx, "PriorityByVersion version:%s err:%v", op.priorityVersion, err)
				return err
			}
			op.priorityVal = pVal
		}

		pri, err := priority.InitPriority(
			ctx,
			red,
			clu.keyPrefix,
			op.priorityVal,
			priority.WithLogger(clu.logger),
			priority.WithInstanceId(clu.instanceId),
			priority.WithSource("cluster"),
		)
		if err != nil {
			clu.logger.Errorf(ctx, "InitPriority err:%v", err)
			return err
		}
		clu.priority = pri
	}

	// 初始化leader
	le, err := leader.InitLeader(
		ctx,
		clu.redis,
		clu.keyPrefix,
		leader.WithLogger(clu.logger),
		leader.WithPriority(clu.priority),
		leader.WithInstanceId(clu.instanceId),
		leader.WithSource("cluster"),
	)
	if err != nil {
		clu.logger.Infof(ctx, "InitLeader err:%v", err)
		return err
	}
	clu.leader = le

	// 初始化心跳
	heart, err := heartbeat.InitHeartBeat(
		ctx,
		clu.redis,
		clu.keyPrefix,
		heartbeat.WithInstanceId(clu.instanceId),
		heartbeat.WithLeader(clu.leader),
		heartbeat.WithLogger(clu.logger),
		heartbeat.WithPriority(clu.priority),
		heartbeat.WithSource("cluster"),
	)
	if err != nil {
		clu.logger.Errorf(ctx, "InitHeartBeat err:%v", err)
		return err
	}
	clu.heartbeat = heart

	// 启动守护进程
	clu.started = true
	clu.queue.leader = clu.leader
	clu.startDaemon()

	clu.logger.Infof(ctx, "InitCluster success keyPrefix:%s instanceId:%s", clu.keyPrefix, clu.instanceId)

	return nil
}

// Stop 停止集群定时器
func (l *Cluster) Stop() {
	for _, v := range l.shards {
		v.stopOnce.Do(v.stop)
	}
}

func (l *Cluster) stop() {
	l.startMu.Lock()
	defer l.startMu.Unlock()
	l.closed = true
	if !l.started {
		select {
		case <-l.queue.stopped:
		default:
			close(l.queue.stopped)
		}
	}
	l.queue.drainOnce.Do(func() { close(l.queue.drain) })
	close(l.stopChan)
	if l.usePriority && l.priority != nil {
		l.priority.Close()
	}
	if l.leader != nil {
		l.leader.Close()
	}
	if l.heartbeat != nil {
		l.heartbeat.Close()
	}
	if l.cancel != nil {
		l.cancel()
	}

	l.wg.Wait()
}

// 守护任务
func (l *Cluster) startDaemon() {

	// 任务调度
	l.wg.Add(1)
	go l.scheduleTasks()

	// 任务执行
	l.wg.Add(1)
	go l.executeTasks()

	l.wg.Add(1)
	go l.cleanExecuteInfoLoop()

	// 上报存活、回收失活实例的任务
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		l.queue.loop(l.ctx, l.stopChan)
	}()

}

func (l *Cluster) cleanExecuteInfoLoop() {
	defer l.wg.Done()

	ticker := time.NewTicker(time.Minute * 5)
	defer ticker.Stop()

	for {
		select {
		case <-l.stopChan:
			return
		case <-l.ctx.Done():
			return
		case <-ticker.C:
			if l.leader.IsLeader() {
				l.cleanExecuteInfo()
			}
		}
	}
}

// 清除过期任务
func (l *Cluster) cleanExecuteInfo() {
	// 移除执行信息
	if err := l.redis.ZRemRangeByScore(l.ctx, l.executeInfoKey, "0", strconv.FormatInt(time.Now().Add(-15*time.Minute).UnixMilli(), 10)).Err(); err != nil {
		l.logger.Errorf(l.ctx, "cleanExecuteInfo ZRemRangeByScore err:%v", err)
	}
}

// scheduleTasks 调度任务（只有leader执行）
func (c *Cluster) scheduleTasks() {
	defer c.wg.Done()

	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	var term string
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-c.queue.drain:
			return
		case <-ticker.C:
			key, token := c.leader.Lease()
			if token == "" || c.usePriority && !c.priority.IsLatest(c.ctx) {
				continue
			}
			if term != token {
				c.workerList.Range(func(k, v any) bool { c.pending.Store(k, v); return true })
				term = token
			}
			if err := c.schedule(key, token); err != nil {
				c.logger.Errorf(c.ctx, "schedule: %v", err)
			}
		}
	}
}

func (c *Cluster) EveryMonth(ctx context.Context, taskId string, day int, hour int, minute int, second int, callback func(ctx context.Context, extendData interface{}) error, extendData interface{}) error {
	// nowTime := time.Now().In(c.location)

	jobData := JobData{
		JobType: JobTypeEveryMonth,
		TaskId:  taskId,
		// CreateTime: nowTime,
		Day:    day,
		Hour:   hour,
		Minute: minute,
		Second: second,
	}

	return c.addJob(ctx, jobData, callback, extendData)
}

// 每周执行一次
// @param ctx context.Context 上下文
// @param taskId string 任务ID
// @param week time.Weekday 周
// @param hour int 小时
// @param minute int 分钟
// @param second int 秒
func (c *Cluster) EveryWeek(ctx context.Context, taskId string, week time.Weekday, hour int, minute int, second int, callback func(ctx context.Context, extendData interface{}) error, extendData interface{}) error {
	// nowTime := time.Now().In(c.location)

	jobData := JobData{
		JobType: JobTypeEveryWeek,
		TaskId:  taskId,
		// CreateTime: nowTime,
		Weekday: week,
		Hour:    hour,
		Minute:  minute,
		Second:  second,
	}

	return c.addJob(ctx, jobData, callback, extendData)
}

// 每天执行一次
func (c *Cluster) EveryDay(ctx context.Context, taskId string, hour int, minute int, second int, callback func(ctx context.Context, extendData interface{}) error, extendData interface{}) error {
	// nowTime := time.Now().In(c.location)

	jobData := JobData{
		JobType: JobTypeEveryDay,
		TaskId:  taskId,
		// CreateTime: nowTime,
		Hour:   hour,
		Minute: minute,
		Second: second,
	}

	return c.addJob(ctx, jobData, callback, extendData)
}

// 每小时执行一次
func (c *Cluster) EveryHour(ctx context.Context, taskId string, minute int, second int, callback func(ctx context.Context, extendData interface{}) error, extendData interface{}) error {
	// nowTime := time.Now().In(c.location)

	jobData := JobData{
		JobType: JobTypeEveryHour,
		TaskId:  taskId,
		// CreateTime: nowTime,
		Minute: minute,
		Second: second,
	}

	return c.addJob(ctx, jobData, callback, extendData)
}

// 每分钟执行一次
func (c *Cluster) EveryMinute(ctx context.Context, taskId string, second int, callback func(ctx context.Context, extendData interface{}) error, extendData interface{}) error {
	// nowTime := time.Now().In(c.location)

	jobData := JobData{
		JobType: JobTypeEveryMinute,
		TaskId:  taskId,
		// CreateTime: nowTime,
		Second: second,
	}

	return c.addJob(ctx, jobData, callback, extendData)
}

// 特定时间间隔
func (c *Cluster) EverySpace(ctx context.Context, taskId string, spaceTime time.Duration, callback func(ctx context.Context, extendData interface{}) error, extendData interface{}) error {

	if spaceTime < c.interval || spaceTime%time.Millisecond != 0 {
		return ErrIntervalTime
	}
	zeroTime := time.Date(2025, 1, 1, 0, 0, 0, 0, c.location)

	jobData := JobData{
		JobType:      JobTypeInterval,
		TaskId:       taskId,
		BaseTime:     zeroTime, // 默认当天的零点
		IntervalTime: spaceTime,
	}

	return c.addJob(ctx, jobData, callback, extendData)
}

// 定时任务
// 使用的是秒级cron表达式，可以使用Option设置cronParser
// @param ctx context.Context 上下文
// @param taskId string 任务ID
// @param cronExpression string cron表达式
// @param callback callback 回调函数
// @param extendData interface{} 扩展数据
// @return error
func (l *Cluster) Cron(ctx context.Context, taskId string, cronExpression string, callback func(ctx context.Context, extendData any) error, extendData any, opt ...Option) error {
	// 固定时间点为20250101 00:00:00，便于计算下一次执行时间
	zeroTime := time.Date(2025, 1, 1, 0, 0, 0, 0, l.location)

	options := newEmptyOptions(opt...)
	cronParser := l.cronParser
	if options.cronParser != nil {
		cronParser = options.cronParser
	}

	sche, err := GetCronSche(cronExpression, cronParser)
	if err != nil {
		l.logger.Errorf(ctx, "Cron cronExpression error:%s", err.Error())
		return err
	}

	jobData := JobData{
		JobType:        JobTypeCron,
		TaskId:         taskId,
		BaseTime:       zeroTime, // 默认当天的零点
		CronExpression: cronExpression,
		CronSchedule:   sche,
	}

	return l.addJob(ctx, jobData, callback, extendData)
}

// 统一添加任务
// @param ctx context.Context 上下文
// @param taskId string 任务ID
// @param jobData *JobData 任务数据
// @param callback callback 回调函数
// @param extendData interface{} 扩展数据
// @return error
func (l *Cluster) addJob(ctx context.Context, jobData JobData, callback func(ctx context.Context, extendData interface{}) error, extendData interface{}) error {
	// 判断是否重复
	if jobData.TaskId == "" {
		return ErrTaskIdEmpty
	}
	if callback == nil {
		return ErrCallbackEmpty
	}
	l = l.shards[shardIndex(jobData.TaskId, len(l.shards))]
	_, err := GetNextTime(time.Now().In(l.location), jobData)
	if err != nil {
		l.logger.Errorf(ctx, "Cluster addJob GetNextTime err:%s", err.Error())
		return err
	}

	t := timerStr{
		Callback:   callback,
		ExtendData: extendData,
		TaskId:     jobData.TaskId,
		JobData:    &jobData,
	}

	if _, loaded := l.workerList.LoadOrStore(jobData.TaskId, t); loaded {
		return ErrTaskIdExists
	}
	l.pending.Store(jobData.TaskId, t)

	l.logger.Infof(ctx, "Cluster addJob taskId:%s", jobData.TaskId)

	return nil
}

func (l *Cluster) executeTasks() {
	defer l.wg.Done()
	l.queue.consume(l.ctx, l.workerChan, func() bool { return !l.usePriority || l.priority.IsLatest(l.ctx) }, l.processTask)
}

// Shutdown stops intake and waits for callbacks and their delivery acknowledgements.
func (l *Cluster) Shutdown(ctx context.Context) error {
	queues := make([]*taskQueue, 0, len(l.shards))
	for _, v := range l.shards {
		v.startMu.Lock()
		if !v.started && !v.closed {
			v.closed = true
			close(v.queue.stopped)
		}
		v.startMu.Unlock()
		queues = append(queues, v.queue)
	}
	return shutdown(ctx, queues, l.Stop)
}

// 执行任务
func (l *Cluster) processTask(d delivery) {
	v, ok := l.workerList.Load(d.task)
	if !ok {
		sleepCtx(l.ctx, l.queue.drain, time.Second)
		l.queue.unknown(l.ctx, d)
		return
	}
	retry := !l.runTask(d, v.(timerStr))
	if retry {
		sleepCtx(l.ctx, l.queue.drain, time.Second)
	}
	l.queue.finish(l.ctx, d, retry)
}

func (l *Cluster) runTask(d delivery, t timerStr) (done bool) {
	taskId := d.task
	lock, err := acquire(l.ctx, l.redis, l.logger, l.lockKey+"_task_"+taskId, l.timeout, l.lockLimit)
	if err != nil {
		l.logger.Errorf(l.ctx, "acquire %s: %v", taskId, err)
		return false
	}
	if lock == nil {
		l.logger.Infof(l.ctx, "skip overlapping task %s", taskId)
		return true
	}
	defer lock.unlock()
	done = true
	begin := time.Now()
	u := uuid.New()
	ctx := context.WithValue(lock.ctx, "trace_id", u.String())
	executeVal := fmt.Sprintf("tid:%s|insId:%s|uuid:%s|time:%s", taskId, l.instanceId, u.String(), begin.Format(time.RFC3339Nano))
	// A paused consumer can resume after another instance recovered the
	// receipt. Validate both the lock and the receipt before dispatch.
	n, err := l.redis.Eval(ctx, `
 if redis.call('GET',KEYS[1])~=ARGV[1] then return -1 end
 if redis.call('HEXISTS',KEYS[2],ARGV[2])==0 then return 0 end
 redis.call('ZADD',KEYS[3],ARGV[3],ARGV[4])
 return 1`, []string{lock.key, l.queue.processingKey + ":receipts", l.executeInfoKey}, lock.token, d.id, begin.UnixMilli(), executeVal).Int()
	if err != nil || n < 0 {
		l.logger.Errorf(ctx, "verify delivery %s: %v", d.id, err)
		return false
	}
	if n == 0 {
		return true
	}
	defer func() {
		if err := recover(); err != nil {
			l.logger.Errorf(ctx, "doTask timer:回调任务panic err:%+v stack:%s", err, string(debug.Stack()))
		}

		l.logger.Infof(ctx, "doTask timer:执行任务耗时:%s %dms", taskId, time.Since(begin).Milliseconds())
	}()

	// 执行任务
	if err := t.Callback(ctx, t.ExtendData); err != nil {
		l.logger.Errorf(ctx, "doTask timer:执行任务失败:%s %+v", taskId, err)
	}

	return
}
