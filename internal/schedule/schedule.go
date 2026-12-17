// Package schedule 计算计划时间，不依赖调度器或 Redis。
package schedule

import (
	"errors"
	"time"

	"github.com/robfig/cron/v3"
)

const (
	JobTypeEveryMonth  = "every_month"  // 每月
	JobTypeEveryWeek   = "every_week"   // 每周
	JobTypeEveryDay    = "every_day"    // 每天
	JobTypeEveryHour   = "every_hour"   // 每小时
	JobTypeEveryMinute = "every_minute" // 每分钟
	JobTypeEverySecond = "every_second" // 每秒
	JobTypeInterval    = "interval"     // 指定时间间隔
	JobTypeCron        = "cron"         // cron表达式
)

// Rule 仅包含计算所需的字段，调度器负责保存任务标识和执行状态。
type Rule struct {
	Kind                      string
	BaseTime                  time.Time
	IntervalTime              time.Duration
	Weekday                   time.Weekday
	Day, Hour, Minute, Second int
	CronExpression            string
	CronSchedule              cron.Schedule
}

// Next 返回严格晚于给定时刻的下次执行时间。
func Next(t time.Time, job Rule) (*time.Time, error) {
	if err := validate(job); err != nil {
		return nil, err
	}

	// 先按当地日历计算，再跳过因夏令时切换而不存在的时间。
	if job.Kind != JobTypeCron && job.Kind != JobTypeInterval && t.Location() != time.UTC {
		wall := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
		for i := 0; i < 1500; i++ {
			next, err := Next(wall, job)
			if err != nil {
				return nil, err
			}
			local := time.Date(next.Year(), next.Month(), next.Day(), next.Hour(), next.Minute(), next.Second(), 0, t.Location())
			if local.After(t) && local.Year() == next.Year() && local.YearDay() == next.YearDay() && local.Hour() == next.Hour() && local.Minute() == next.Minute() && local.Second() == next.Second() {
				return &local, nil
			}
			wall = *next
		}
		return nil, ErrExecuteTime
	}
	var next *time.Time
	var err error

	switch job.Kind {
	case JobTypeEveryMonth:
		next, err = calculateNextMonthTime(t, job)
	case JobTypeEveryWeek:
		next, err = calculateNextWeekTime(t, job)
	case JobTypeEveryDay:
		next, err = calculateNextDayTime(t, job)
	case JobTypeEveryHour:
		next, err = calculateNextHourTime(t, job)
	case JobTypeEveryMinute:
		next, err = calculateNextMinuteTime(t, job)
	case JobTypeInterval:
		next, err = calculateNextInterval(t, job)
	case JobTypeCron:
		next, err = calculateNextCronTime(t, job)
	default:
		return nil, errors.New("未知的任务类型: " + job.Kind)
	}

	if err != nil {
		return nil, err
	}

	if next.IsZero() || !next.After(t) {
		return nil, ErrExecuteTime
	}
	return next, nil
}

// 参数校验
func validate(job Rule) error {
	switch job.Kind {
	case JobTypeEveryMonth:
		if job.Day < 1 || job.Day > 31 {
			return ErrMonthDay
		}
	case JobTypeEveryWeek:
		if job.Weekday < time.Sunday || job.Weekday > time.Saturday {
			return ErrWeekday
		}
	case JobTypeEveryDay:
		if job.Hour < 0 || job.Hour > 23 {
			return ErrHour
		}
	case JobTypeEveryHour:
		if job.Minute < 0 || job.Minute > 59 {
			return ErrMinute
		}
	case JobTypeEveryMinute:
		if job.Second < 0 || job.Second > 59 {
			return ErrSecond
		}
	case JobTypeInterval:
		if job.IntervalTime <= 0 {
			return ErrIntervalTime
		}
		if job.BaseTime.IsZero() {
			return ErrBaseTime
		}
	case JobTypeCron:
		if job.CronExpression == "" {
			return ErrCronExpression
		}
		if job.CronSchedule == nil {
			return ErrCronParser
		}

	}

	if job.Hour < 0 || job.Hour > 23 {
		return ErrHour
	}
	if job.Minute < 0 || job.Minute > 59 {
		return ErrMinute
	}
	if job.Second < 0 || job.Second > 59 {
		return ErrSecond
	}

	return nil
}
