package timerx

import (
	"time"

	"github.com/robfig/cron/v3"
	"github.com/yuninks/timerx/logger"
)

type Options struct {
	shards              int            // 分片数
	panicRetry          bool           // 是否重试
	interval, lockLimit time.Duration  // 分布式调度间隔，锁定时间
	logger              logger.Logger  // 日志
	location            *time.Location // 时区
	timeout             time.Duration  // 任务最长执行时间
	priorityType        priorityType   // 策略类型 0.不使用 1.优先级 2.版本
	priorityVal         int64          // 策略优先级
	priorityVersion     string         // 策略版本的集
	batchSize           int            // 每批转移的任务数量
	maxRunCount         int            // 单个任务最大运行次数 0代表不限
	maxWorkers          int            // 最大工作协程数
	cronParser          *cron.Parser   // cron表达式解析器
	allowNilFunc        bool           // 允许注册nil函数
}

type priorityType int8

const (
	priorityTypeNone     priorityType = 0 // 不使用优先级
	priorityTypePriority priorityType = 1
	priorityTypeVersion  priorityType = 2 // 版本
)

func defaultOptions() Options {
	// 默认使用Linux的定时任务兼容
	parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)

	return Options{
		shards:       1,
		interval:     200 * time.Millisecond,
		lockLimit:    24 * time.Hour,
		logger:       logger.NewLogger(),
		location:     time.Local,
		timeout:      time.Hour,
		priorityType: priorityTypeNone,
		priorityVal:  0,
		batchSize:    100,
		maxRunCount:  0,
		maxWorkers:   100,
		cronParser:   &parser,
		allowNilFunc: false,
	}
}

type Option func(*Options)

// 返回带默认值的配置
func newOptions(opts ...Option) Options {
	o := defaultOptions()
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// 返回空的配置
func newEmptyOptions(opts ...Option) Options {
	o := Options{}
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// WithLogger 设置日志。
func WithLogger(log logger.Logger) Option {
	return func(o *Options) {
		o.logger = log
	}
}

// WithLocation 设定时区。
func WithLocation(zone *time.Location) Option {
	return func(o *Options) {
		o.location = zone
	}
}

// WithAllowNilFunc 允许创建仅投递任务的 Once 实例。
func WithAllowNilFunc(allow bool) Option {
	return func(o *Options) {
		o.allowNilFunc = allow
	}
}

// WithTimeout 设置任务最长执行时间。
func WithTimeout(d time.Duration) Option {
	return func(o *Options) {
		o.timeout = d
	}
}

// WithPriority 设置优先级。
func WithPriority(priority int64) Option {
	return func(o *Options) {
		o.priorityType = priorityTypePriority
		o.priorityVal = priority
	}
}

// WithPriorityByVersion 按版本号设置优先级。
func WithPriorityByVersion(version string) Option {
	return func(o *Options) {
		o.priorityType = priorityTypeVersion
		o.priorityVersion = version
	}
}

// WithBatchSize 设置每批转移的任务数量。
func WithBatchSize(size int) Option {
	return func(o *Options) {
		if size <= 1 {
			size = 1
		}
		o.batchSize = size
	}
}

// WithMaxRetryCount 限制一次性任务的重试次数。
func WithMaxRetryCount(count int) Option {
	return func(o *Options) {
		if count < 0 {
			count = 0
		}
		o.maxRunCount = count
	}
}

// WithMaxWorkers 设置每个分片的最大并发回调数。
func WithMaxWorkers(count int) Option {
	return func(o *Options) {
		if count <= 0 {
			count = 100
		}
		o.maxWorkers = count
	}
}

// WithCronParser 添加cron表达式解析器。
func WithCronParser(parser cron.Parser) Option {
	return func(o *Options) {
		o.cronParser = &parser
	}
}

// WithCronParserSecond 使用秒级 Cron 表达式。
// "*/5 * * * * ?" => 每隔5秒执行一次
// "0 0 0 * * ?" => 每天零点执行一次
// "0 0 0 1 * ?" => 每月1日零点执行一次
// "0 */5 * * * ?" => 每隔5分钟执行一次
func WithCronParserSecond() Option {
	return func(o *Options) {
		parser := cron.NewParser(cron.Second | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)
		o.cronParser = &parser
	}
}

// WithCronParserOption 设置cron表达式解析器。
func WithCronParserOption(options cron.ParseOption) Option {
	return func(o *Options) {
		parser := cron.NewParser(options)
		o.cronParser = &parser
	}
}

// WithCronParserLinux 使用兼容 Linux 的五段式 Cron 表达式。
func WithCronParserLinux() Option {
	return func(o *Options) {
		parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
		o.cronParser = &parser
	}
}

// WithCronParserDescriptor 启用 Cron 描述符。
func WithCronParserDescriptor() Option {
	return func(o *Options) {
		parser := cron.NewParser(cron.Descriptor)
		o.cronParser = &parser
	}
}

// WithShards 设置分片数。所有实例必须使用相同的分片数。
func WithShards(n int) Option { return func(o *Options) { o.shards = n } }

// WithPanicRetry 设置 Once 回调发生 panic 后是否重试，默认直接写入死信。
func WithPanicRetry(enabled bool) Option { return func(o *Options) { o.panicRetry = enabled } }

// WithScheduleInterval 设置分布式调度间隔，最小为 1 毫秒。
func WithScheduleInterval(d time.Duration) Option { return func(o *Options) { o.interval = d } }

// WithLockLimit 限制回调忽略取消信号时的最长续锁时间。
func WithLockLimit(d time.Duration) Option { return func(o *Options) { o.lockLimit = d } }
