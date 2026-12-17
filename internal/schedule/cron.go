package schedule

import (
	"github.com/robfig/cron/v3"
	"time"
)

func calculateNextCronTime(t time.Time, job Rule) (*time.Time, error) {
	if job.CronExpression == "" {
		return nil, ErrCronExpression
	}
	if job.CronSchedule == nil {
		return nil, ErrCronParser
	}

	next := job.CronSchedule.Next(t)
	if next.IsZero() || !next.After(t) {
		return nil, ErrCronExpression
	}
	return &next, nil
}

// ParseCron 使用指定的解析器解析表达式。
func ParseCron(expression string, cronParser *cron.Parser) (cron.Schedule, error) {
	if expression == "" {
		return nil, ErrCronExpression
	}
	if cronParser == nil {
		return nil, ErrCronParser
	}
	return cronParser.Parse(expression)
}
