package timerx

import (
	"context"
	"time"

	"github.com/robfig/cron/v3"
	"github.com/yuninks/timerx/internal/schedule"
)

type registeredTask struct {
	Callback   func(ctx context.Context, extendData any) error // 需要回调的方法
	running    chan struct{}                                   // 本机模式下防止同一任务并发执行
	TaskId     string                                          // 任务ID 全局唯一键
	ExtendData any                                             // 附加参数
	JobData    *JobData                                        // 任务时间数据
}

// JobType 表示调度规则的类型。
type JobType string

const (
	JobTypeEveryMonth  JobType = schedule.JobTypeEveryMonth  // 每月
	JobTypeEveryWeek   JobType = schedule.JobTypeEveryWeek   // 每周
	JobTypeEveryDay    JobType = schedule.JobTypeEveryDay    // 每天
	JobTypeEveryHour   JobType = schedule.JobTypeEveryHour   // 每小时
	JobTypeEveryMinute JobType = schedule.JobTypeEveryMinute // 每分钟
	JobTypeEverySecond JobType = schedule.JobTypeEverySecond // 每秒
	JobTypeInterval    JobType = schedule.JobTypeInterval    // 指定时间间隔
	JobTypeCron        JobType = schedule.JobTypeCron        // cron表达式
)

// JobData 描述周期任务的时间规则和下一次执行时间。
type JobData struct {
	JobType        JobType       // 任务类型
	TaskId         string        // 任务 ID，保留原字段名以兼容已有调用方
	NextTime       time.Time     // 下次执行时间
	BaseTime       time.Time     // 基准时间(间隔的基准时间)
	IntervalTime   time.Duration // 任务间隔时间
	Month          time.Month    // 每年的第几个月
	Weekday        time.Weekday  // 每周的周几
	Day            int           // 每月的第几天
	Hour           int           // 每天的第几个小时
	Minute         int           // 每小时的第几分钟
	Second         int           // 每分钟的第几秒
	CronExpression string        // cron表达式
	CronSchedule   cron.Schedule // cron表达式解析后的数据
}
