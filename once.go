package timerx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/yuninks/lockx"
	"github.com/yuninks/timerx/heartbeat"
	"github.com/yuninks/timerx/leader"
	"github.com/yuninks/timerx/logger"
	"github.com/yuninks/timerx/priority"
)

// 功能描述
// 1. 任务可以多节点发布
// 2. 同一任务以租约锁互斥，回调应能处理故障重投
// 3. 任务执行失败支持快捷重新加入队列

// 单次的任务队列
type Once struct {
	lifecycle
	shards     []*Once
	panicRetry bool

	ctx              context.Context       // ctx
	cancel           context.CancelFunc    // cancel
	logger           logger.Logger         // 日志
	zsetKey          string                // 任务列表 有序集合
	listKey          string                // 列表
	globalLockPrefix string                // 全局锁的前缀
	redis            redis.UniversalClient // Redis
	worker           Callback              // 回调
	keyPrefix        string                //
	priority         *priority.Priority    // 全局优先级
	usePriority      bool                  //
	batchSize        int                   // 每批大小
	wg               sync.WaitGroup        //

	stopChan   chan struct{} //
	stopOnce   sync.Once     //
	instanceId string        // 实例ID
	queue      *taskQueue    // 就绪队列

	leader    *leader.Leader // 领导
	heartbeat *heartbeat.HeartBeat

	executeInfoKey string        // 执行情况的key 有序集合
	keySeparator   string        // 分割符
	timeout        time.Duration // 任务执行超时时间

	maxRunCount int           // 最大重试次数 0代表不限
	workerChan  chan struct{} // worker
}

type OnceWorkerResp struct {
	Retry      bool          // 是否重试 true
	DelayTime  time.Duration // 等待时间
	AttachData any           // 附加数据
}

type OnceTaskType string

// 需要考虑执行失败重新放入队列的情况
type Callback interface {
	// 任务执行
	// @param jobType string 任务类型
	// @param uniTaskId string 任务唯一标识
	// @param data interface{} 任务数据
	// @return WorkerCode 任务执行结果
	// @return time.Duration 任务执行时间间隔
	Worker(ctx context.Context, taskType OnceTaskType, taskId string, attachData any) *OnceWorkerResp
}

type extendData struct {
	TaskTimes []time.Time
	Data      any
	RunCount  int // 运行次数
	JobType   jobType
	Version   string `json:",omitempty"` // 每次保存都不同，用于识别执行期间任务是否被重新保存
}

type jobType string

const (
	jobTypeOnce = "once"
	jobTypeList = "list"
)

// 保存方式
type saveMode string

const (
	saveModeOverwrite saveMode = "overwrite" // 覆盖
	saveModeCreate    saveMode = "create"    // 任务不存在才保存
	saveModeUnchanged saveMode = "unchanged" // 任务数据未变化才保存
)

// 待保存的任务
type saveArgs struct {
	redisKey string
	data     []byte
	nextTime time.Time
	expire   time.Duration
}

// 初始化
func InitOnce(ctx context.Context, re redis.UniversalClient, keyPrefix string, call Callback, opts ...Option) (*Once, error) {
	op := newOptions(opts...)
	if err := op.validate(keyPrefix); err != nil {
		return nil, err
	}
	if op.priorityType == priorityTypeVersion {
		if _, err := priority.PriorityByVersion(op.priorityVersion); err != nil {
			return nil, err
		}
	}
	var shards []*Once
	for i := 0; i < op.shards; i++ {
		item, err := newOnceShard(ctx, re, shardPrefix(keyPrefix, i, op.shards), call, op)
		if err != nil {
			for _, v := range shards {
				v.stopOnce.Do(v.close)
			}
			return nil, err
		}
		shards = append(shards, item)
	}
	shards[0].shards = shards
	return shards[0], nil
}

func newOnceShard(ctx context.Context, re redis.UniversalClient, keyPrefix string, call Callback, op Options) (*Once, error) {

	if re == nil {
		op.logger.Errorf(ctx, "redis client is nil")
		return nil, errors.New("redis client is nil")
	}

	if call == nil && !op.allowNilFunc {
		op.logger.Errorf(ctx, "worker callback is nil")
		return nil, errors.New("worker callback is nil")
	}

	// 清理 keyPrefix 中的 {} 字符，避免破坏 Redis Cluster hash tag
	keyPrefix = sanitizeKeyPrefix(keyPrefix)

	ctx, cancel := context.WithCancel(ctx)

	u, err := uuid.NewV7()
	if err != nil {
		op.logger.Errorf(ctx, "InitOnce uuid.NewV7 err:%v, using fallback", err)
		u = uuid.New()
	}

	wo := &Once{
		lifecycle:        lifecycle{interval: op.interval, lockLimit: op.lockLimit},
		panicRetry:       op.panicRetry,
		ctx:              ctx,
		cancel:           cancel,
		logger:           op.logger,
		zsetKey:          fmt.Sprintf("timer:{%s}:once_zset", keyPrefix),
		listKey:          fmt.Sprintf("timer:{%s}:once_list", keyPrefix),
		executeInfoKey:   fmt.Sprintf("timer:{%s}:once_execinfo", keyPrefix),
		globalLockPrefix: fmt.Sprintf("timer:{%s}:once_lock:", keyPrefix),
		usePriority:      false,
		redis:            re,
		worker:           call,
		keyPrefix:        keyPrefix,
		batchSize:        op.batchSize,
		stopChan:         make(chan struct{}),
		instanceId:       u.String(),
		keySeparator:     "[:]",
		timeout:          op.timeout,
		maxRunCount:      op.maxRunCount,
		workerChan:       make(chan struct{}, op.maxWorkers),
	}

	wo.queue = newTaskQueue(
		re,
		wo.logger,
		wo.listKey,
		fmt.Sprintf("timer:{%s}:once_instances", keyPrefix),
		fmt.Sprintf("timer:{%s}:once_processing:", keyPrefix),
		wo.instanceId,
	)
	wo.queue.cancel = cancel
	wo.queue.limit = op.lockLimit

	// 不需要回调
	if call == nil {
		close(wo.queue.stopped)
		return wo, nil
	}

	// 初始化优先级
	if op.priorityType != priorityTypeNone {

		wo.usePriority = true

		if op.priorityType == priorityTypeVersion {
			pVal, err := priority.PriorityByVersion(op.priorityVersion)
			if err != nil {
				wo.logger.Errorf(ctx, "PriorityByVersion version:%s err:%v", op.priorityVersion, err)
				return nil, err
			}
			op.priorityVal = pVal
		}

		pri, err := priority.InitPriority(
			ctx,
			re,
			keyPrefix,
			op.priorityVal,
			priority.WithLogger(wo.logger),
			priority.WithInstanceId(wo.instanceId),
			priority.WithSource("once"),
		)
		if err != nil {
			wo.logger.Errorf(ctx, "InitPriority err:%v", err)
			return nil, err
		}
		wo.priority = pri
	}

	// 初始化leader
	le, err := leader.InitLeader(
		ctx,
		re,
		wo.keyPrefix,
		leader.WithLogger(wo.logger),
		leader.WithPriority(wo.priority),
		leader.WithInstanceId(wo.instanceId),
		leader.WithSource("once"),
	)
	if err != nil {
		wo.logger.Infof(ctx, "InitLeader err:%v", err)
		return nil, err
	}
	wo.leader = le

	// 初始化心跳
	heart, err := heartbeat.InitHeartBeat(
		ctx,
		re,
		wo.keyPrefix,
		heartbeat.WithInstanceId(wo.instanceId),
		heartbeat.WithLeader(wo.leader),
		heartbeat.WithLogger(wo.logger),
		heartbeat.WithPriority(wo.priority),
		heartbeat.WithSource("once"),
	)
	if err != nil {
		wo.logger.Errorf(ctx, "InitHeartBeat err:%v", err)
		return nil, err
	}
	wo.heartbeat = heart

	wo.queue.leader = wo.leader
	wo.startDaemon()

	return wo, nil
}

// Close 停止集群定时器
func (l *Once) Close() {
	for _, v := range l.shards {
		v.stopOnce.Do(v.close)
	}
}

func (l *Once) close() {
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
	l.cancel()
	l.wg.Wait()
}

func (l *Once) startDaemon() {

	// 任务调度
	l.wg.Add(1)
	go l.scheduleTasks()

	// 任务执行
	l.wg.Add(1)
	go l.executeTasks()

	// 清理过期任务
	l.wg.Add(1)
	go l.cleanExecuteInfoLoop()

	// 上报存活、回收失活实例的任务
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		l.queue.loop(l.ctx, l.stopChan)
	}()

}

func (l *Once) cleanExecuteInfoLoop() {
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
func (l *Once) cleanExecuteInfo() {
	// 移除执行信息
	if err := l.redis.ZRemRangeByScore(l.ctx, l.executeInfoKey, "0", strconv.FormatInt(time.Now().Add(-15*time.Minute).UnixMilli(), 10)).Err(); err != nil {
		l.logger.Errorf(l.ctx, "cleanExecuteInfo ZRemRangeByScore err:%v", err)
	}
}

// 任务调度 领导
func (l *Once) scheduleTasks() {
	defer l.wg.Done()

	timer := time.NewTicker(l.interval)
	defer timer.Stop()

	for {
		select {
		case <-l.stopChan:
			return
		case <-l.ctx.Done():
			return
		case <-l.queue.drain:
			return
		case <-timer.C:
			// 优先级
			if l.usePriority {
				if !l.priority.IsLatest(l.ctx) {
					continue
				}
			}
			// 领导
			if !l.leader.IsLeader() {
				continue
			}

			l.batchGetTasks()
		}
	}

}

// 任务执行
func (l *Once) executeTasks() {
	defer l.wg.Done()
	l.queue.consume(l.ctx, l.workerChan, func() bool { return !l.usePriority || l.priority.IsLatest(l.ctx) }, l.processTask)
}

// Shutdown stops intake and waits for callbacks and their delivery acknowledgements.
func (l *Once) Shutdown(ctx context.Context) error {
	queues := make([]*taskQueue, 0, len(l.shards))
	for _, v := range l.shards {
		queues = append(queues, v.queue)
	}
	return shutdown(ctx, queues, l.Close)
}

func (l *Once) buildRedisKey(taskType OnceTaskType, taskId string) string {
	return fmt.Sprintf("%s%s%s", taskType, l.keySeparator, taskId)
}

// 解析Redis Key
func (l *Once) parseRedisKey(key string) (OnceTaskType, string, error) {
	parts := strings.SplitN(key, l.keySeparator, 2)
	if len(parts) < 2 || parts[1] == "" {
		return "", "", fmt.Errorf("invalid key format: %s", key)
	}
	return OnceTaskType(parts[0]), parts[1], nil
}

// 添加任务(覆盖)
// 重复插入就代表覆盖
// @param jobType string 任务类型
// @param uniTaskId string 任务唯一标识
// @param delayTime time.Duration 延迟时间
// @param attachData interface{} 附加数据
func (l *Once) Save(ctx context.Context, taskType OnceTaskType, taskId string, delayTime time.Duration, attachData any) error {
	if delayTime < 0 {
		delayTime = 0
	}
	execTime := time.Now().Add(delayTime)
	return l.save(ctx, jobTypeOnce, taskType, taskId, []time.Time{execTime}, attachData, 0)
}

// 指定时间添加任务(覆盖)
func (l *Once) SaveByTime(ctx context.Context, taskType OnceTaskType, taskId string, executeTime time.Time, attachData any) error {
	return l.save(ctx, jobTypeOnce, taskType, taskId, []time.Time{executeTime}, attachData, 0)
}

func (l *Once) SaveByList(ctx context.Context, taskType OnceTaskType, taskId string, executeTimes []time.Time, attachData any, runCount int) error {
	return l.save(ctx, jobTypeList, taskType, taskId, executeTimes, attachData, runCount)
}

// 添加任务(覆盖)
// 重复插入就代表覆盖
func (w *Once) save(ctx context.Context, jobType jobType, taskType OnceTaskType, taskId string, taskTimes []time.Time, attachData any, runCount int) error {
	if err := validateID(taskType, taskId); err != nil {
		return err
	}
	w = w.route(taskType, taskId)
	args, err := w.prepareSave(ctx, jobType, taskType, taskId, taskTimes, attachData, runCount)
	if err != nil {
		return err
	}
	return w.execSave(ctx, saveModeOverwrite, args)
}

// 校验并生成待保存的数据（不访问Redis）
func (w *Once) prepareSave(ctx context.Context, jobType jobType, taskType OnceTaskType, taskId string, taskTimes []time.Time, attachData any, runCount int) (*saveArgs, error) {
	if len(taskTimes) == 0 {
		w.logger.Errorf(ctx, "delay time must be positive taskType:%v taskId:%v attachData:%v runCount:%v", taskType, taskId, attachData, runCount)
		return nil, ErrExecuteTime
	}

	if jobType == jobTypeList && (runCount < 0 || len(taskTimes) <= runCount) {
		w.logger.Errorf(ctx, "delay time must be positive taskType:%v taskId:%v attachData:%v runCount:%v", taskType, taskId, attachData, runCount)
		return nil, ErrRunCount
	}

	// 根据时间从小到大排序
	taskTimes = append([]time.Time(nil), taskTimes...)
	sort.Slice(taskTimes, func(i, j int) bool {
		return taskTimes[i].Before(taskTimes[j])
	})

	if taskTimes[0].IsZero() {
		w.logger.Errorf(ctx, "execute time is zero taskType:%v taskId:%v attachData:%v runCount:%v", taskType, taskId, attachData, runCount)
		return nil, ErrExecuteTime
	}

	now := time.Now()

	// 单次任务的时间已到(含延迟为0)代表立即执行；时间列表全部过期才报错
	latestTime := taskTimes[len(taskTimes)-1]
	if jobType == jobTypeList && latestTime.Before(now) {
		w.logger.Errorf(ctx, "delay time must be positive taskType:%v taskId:%v attachData:%v runCount:%v", taskType, taskId, attachData, runCount)
		return nil, ErrDelayTime
	}

	nextTime := taskTimes[0]
	if jobType == jobTypeList {
		nextTime = taskTimes[runCount]
	}

	ed := extendData{
		TaskTimes: taskTimes,
		Data:      attachData,
		RunCount:  runCount,
		JobType:   jobType,
		Version:   uuid.NewString(),
	}
	b, err := json.Marshal(ed)
	if err != nil {
		w.logger.Errorf(ctx, "save json.Marshal err:%v taskType:%v taskId:%v", err, taskType, taskId)
		return nil, err
	}

	// 数据保留到最后一次执行时间之后
	expiresTime := latestTime
	if expiresTime.Before(now) {
		expiresTime = now
	}

	return &saveArgs{
		redisKey: w.buildRedisKey(taskType, taskId),
		data:     b,
		nextTime: nextTime,
		expire:   expiresTime.Add(time.Minute * 30).Sub(now),
	}, nil
}

// 原子地写入任务数据和执行时间
func (w *Once) execSave(ctx context.Context, mode saveMode, args *saveArgs) error {
	script := `
	if ARGV[1] == 'create' then
		if redis.call('EXISTS', KEYS[1]) == 1 or redis.call('ZSCORE', KEYS[2], ARGV[5]) then
			return 0
		end
	end
	redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
	redis.call('ZADD', KEYS[2], ARGV[4], ARGV[5])
	return 1
	`
	dataKey := fmt.Sprintf("timer:{%s}:once_data:%s", w.keyPrefix, args.redisKey)
	saved, err := w.redis.Eval(
		ctx,
		script,
		[]string{dataKey, w.zsetKey},
		string(mode),
		args.data,
		args.expire.Milliseconds(),
		args.nextTime.UnixMilli(),
		args.redisKey,
	).Int64()
	if err != nil {
		w.logger.Errorf(ctx, "save task failed:%v key:%s mode:%s", err, args.redisKey, mode)
		return err
	}
	if saved == 0 {
		return ErrTaskExists
	}

	return nil
}

// 添加任务(不覆盖)
func (l *Once) Create(ctx context.Context, taskType OnceTaskType, taskId string, delayTime time.Duration, attachData any) error {
	if delayTime <= 0 {
		delayTime = 0
	}
	execTime := time.Now().Add(delayTime)
	return l.create(ctx, jobTypeOnce, taskType, taskId, []time.Time{execTime}, attachData, 0)
}

// 指定时间执行(不覆盖)
func (l *Once) CreateByTime(ctx context.Context, taskType OnceTaskType, taskId string, executeTime time.Time, attachData any) error {
	return l.create(ctx, jobTypeOnce, taskType, taskId, []time.Time{executeTime}, attachData, 0)
}

// 指定多个时间执行(不覆盖)
func (l *Once) CreateByList(ctx context.Context, taskType OnceTaskType, taskId string, taskTimes []time.Time, attachData any) error {
	return l.create(ctx, jobTypeList, taskType, taskId, taskTimes, attachData, 0)
}

func (l *Once) create(ctx context.Context, jobType jobType, taskType OnceTaskType, taskId string, taskTimes []time.Time, attachData any, runCount int) error {
	if err := validateID(taskType, taskId); err != nil {
		return err
	}
	l = l.route(taskType, taskId)
	args, err := l.prepareSave(ctx, jobType, taskType, taskId, taskTimes, attachData, runCount)
	if err != nil {
		return err
	}

	// 这里加一个全局锁
	lock, err := lockx.NewGlobalLock(ctx, l.redis, l.globalLockPrefix+args.redisKey)
	if err != nil {
		l.logger.Errorf(ctx, "create timer:获取锁失败:%s", taskId)
		return err
	}
	// 锁被占用时 lockx 返回 redis.Nil：同ID任务正在创建或执行
	b, err := lock.Lock()
	if err != nil && !errors.Is(err, redis.Nil) {
		l.logger.Errorf(ctx, "create timer:获取锁失败:%s %+v", taskId, err)
		return err
	}
	if !b {
		l.logger.Errorf(ctx, "create task is creating or running taskType:%v taskId:%v", taskType, taskId)
		return ErrTaskExists
	}
	defer lock.Unlock()

	// 任务数据存在即任务存在（包括已到期、正在等待执行的任务）
	err = l.execSave(ctx, saveModeCreate, args)
	if errors.Is(err, ErrTaskExists) {
		l.logger.Errorf(ctx, "task exists taskType:%v taskId:%v attachData:%v runCount:%v", taskType, taskId, attachData, runCount)
	}
	return err
}

// 删除任务
func (w *Once) Delete(taskType OnceTaskType, taskId string) error {
	if err := validateID(taskType, taskId); err != nil {
		return err
	}
	w = w.route(taskType, taskId)
	redisKey := w.buildRedisKey(taskType, taskId)
	dataKey := fmt.Sprintf("timer:{%s}:once_data:%s", w.keyPrefix, redisKey)

	pipe := w.redis.TxPipeline()
	pipe.Del(w.ctx, dataKey)
	pipe.ZRem(w.ctx, w.zsetKey, redisKey)

	_, err := pipe.Exec(w.ctx)
	if err != nil {
		w.logger.Errorf(w.ctx, "delete task failed:%v", err)
		return err
	}

	return nil
}

// 获取任务
func (l *Once) Get(taskType OnceTaskType, taskId string) (any, error) {
	if err := validateID(taskType, taskId); err != nil {
		return nil, err
	}
	l = l.route(taskType, taskId)
	redisKey := l.buildRedisKey(taskType, taskId)
	dataKey := fmt.Sprintf("timer:{%s}:once_data:%s", l.keyPrefix, redisKey)
	str, err := l.redis.Get(l.ctx, dataKey).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, nil
		}
		return nil, err
	}
	var ed extendData
	if err := json.Unmarshal([]byte(str), &ed); err != nil {
		return nil, err
	}
	return ed.Data, nil
}

func (l *Once) processTask(d delivery) {
	if !l.runTask(d) {
		sleepCtx(l.ctx, l.queue.drain, time.Second)
		l.queue.finish(l.ctx, d, true)
	}
}

func (l *Once) runTask(d delivery) (done bool) {
	key := d.task
	taskType, taskId, err := l.parseRedisKey(key)
	if err != nil {
		l.logger.Errorf(l.ctx, "invalid task: %v", err)
		l.queue.unknown(l.ctx, d)
		return true
	}
	lock, err := acquire(l.ctx, l.redis, l.logger, l.globalLockPrefix+key, l.timeout, l.lockLimit)
	if err != nil {
		l.logger.Errorf(l.ctx, "acquire %s: %v", key, err)
		return false
	}
	if lock == nil {
		return false
	}
	defer lock.unlock()
	begin := time.Now()
	u := uuid.New()
	ctx := context.WithValue(lock.ctx, "trace_id", u.String())
	// 上报执行情况
	executeVal := fmt.Sprintf("tid:%s|insId:%s|uuid:%s|time:%s", key, l.instanceId, u.String(), begin.Format(time.RFC3339Nano))
	if err := l.redis.ZAdd(ctx, l.executeInfoKey, redis.Z{
		Score:  float64(begin.UnixMilli()),
		Member: executeVal,
	}).Err(); err != nil {
		l.logger.Errorf(ctx, "processTask ZAdd executeInfo err:%v", err)
	}

	defer func() {
		if err := recover(); err != nil {
			l.logger.Errorf(ctx, "processTask panic:%s stack:%s", err, string(debug.Stack()))
		}
	}()

	// 读取数据
	// 任务还在等待执行时间(取出后被重新保存)时不执行，到期后会再次进入就绪队列
	// 数据的有效期延长到覆盖本次执行，避免执行期间过期导致重试被丢弃
	loadScript := `
	if redis.call('GET',KEYS[3])~=ARGV[3] or not redis.call('HGET',KEYS[4],ARGV[4]) then return redis.error_reply('stale delivery') end
 if redis.call('ZSCORE', KEYS[2], ARGV[1]) then
		return false
	end
	local data = redis.call('GET', KEYS[1])
	if data then
		local ttl = redis.call('PTTL', KEYS[1])
		if ttl >= 0 and ttl < tonumber(ARGV[2]) then
			redis.call('PEXPIRE', KEYS[1], ARGV[2])
		end
	end
	return data
	`
	dataKey := fmt.Sprintf("timer:{%s}:once_data:%s", l.keyPrefix, key)
	keepAlive := l.timeout + time.Minute
	str, err := l.redis.Eval(ctx, loadScript, []string{dataKey, l.zsetKey, lock.key, l.queue.processingKey + ":receipts"}, key, keepAlive.Milliseconds(), lock.token, d.id).Text()
	if err != nil {
		l.logger.Errorf(ctx, "processTask load data key:%s err:%s", key, err)
		// 数据不存在代表任务已删除或已完成
		if errors.Is(err, redis.Nil) {
			l.queue.finish(ctx, d, false)
			return true
		}
		return false
	}
	var ed extendData
	var retry *saveArgs
	reason := ""
	if err := json.Unmarshal([]byte(str), &ed); err != nil {
		reason = "invalid JSON"
	} else {
		resp, panicked := l.callWorker(ctx, taskType, taskId, ed.Data)
		if panicked {
			reason = "panic"
			if l.panicRetry {
				resp = &OnceWorkerResp{Retry: true, DelayTime: time.Second}
			}
		}
		if resp != nil && resp.Retry {
			ed.RunCount++
			limit := l.maxRunCount
			if panicked && limit == 0 {
				limit = 3
			}
			if limit > 0 && ed.RunCount > limit {
				reason = "retry limit"
			} else {
				if ed.JobType == jobTypeOnce {
					ed.TaskTimes = []time.Time{time.Now().Add(max(resp.DelayTime, 0))}
				}
				if resp.AttachData != nil {
					ed.Data = resp.AttachData
				}
				retry, err = l.prepareSave(ctx, ed.JobType, taskType, taskId, ed.TaskTimes, ed.Data, ed.RunCount)
				if err != nil {
					reason = err.Error()
				}
			}
		}
	}
	return l.finalize(ctx, d, lock, dataKey, str, retry, reason)
}

func (l *Once) callWorker(ctx context.Context, t OnceTaskType, id string, data any) (resp *OnceWorkerResp, panicked bool) {
	defer func() {
		if v := recover(); v != nil {
			l.logger.Errorf(ctx, "worker panic %s: %v stack:%s", id, v, debug.Stack())
			panicked = true
		}
	}()
	return l.worker.Worker(ctx, t, id, data), false
}

// CAS, optional retry/dead-letter and ACK share one script. A lost reply can
// be retried safely because the receipt is consumed exactly once.
func (l *Once) finalize(parent context.Context, d delivery, lock *taskLock, dataKey, raw string, retry *saveArgs, reason string) bool {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), queueOpTimeout)
	defer cancel()
	keys := append(l.queue.keys(l.instanceId), dataKey, l.zsetKey, lock.key, l.listKey+":dead")
	args := []any{d.id, lock.token, raw, reason, "complete"}
	if retry != nil {
		args[4] = string(saveModeUnchanged)
		args = append(args, retry.data, retry.expire.Milliseconds(), retry.nextTime.UnixMilli())
	}
	const script = `
 local id=redis.call('HGET',KEYS[2],ARGV[1])
 if not id then return 0 end
 if redis.call('GET',KEYS[7])~=ARGV[2] then return -1 end
 if redis.call('GET',KEYS[5])==ARGV[3] then
  if ARGV[5]=='unchanged' then
   redis.call('SET',KEYS[5],ARGV[6],'PX',ARGV[7])
   redis.call('ZADD',KEYS[6],ARGV[8],id)
  else
   if ARGV[4]~='' then
    redis.call('LPUSH',KEYS[8],cjson.encode({task=id,reason=ARGV[4],data=ARGV[3],receipt=ARGV[1]}))
   end
   redis.call('ZREM',KEYS[6],id)
   redis.call('DEL',KEYS[5])
  end
 end
 ` + releaseReceipt + `return 1`
	for attempt := 0; ; attempt++ {
		n, err := l.redis.Eval(ctx, script, keys, args...).Int()
		if err == nil && n >= 0 {
			return true
		}
		l.logger.Errorf(ctx, "finalize %s result=%d: %v", d.task, n, err)
		if n < 0 || attempt >= 3 || !sleepCtx(ctx, nil, (100*time.Millisecond)<<attempt) {
			return false
		}
	}
}
