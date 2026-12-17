package timerx

import (
	"time"

	"github.com/robfig/cron/v3"
	"github.com/yuninks/timerx/internal/schedule"
)

// GetNextTime 计算任务在 t 之后的首次执行时间。
func GetNextTime(t time.Time, job JobData) (*time.Time, error) {
	return schedule.Next(t, schedule.Rule{
		Kind: string(job.JobType), BaseTime: job.BaseTime, IntervalTime: job.IntervalTime,
		Weekday: job.Weekday, Day: job.Day, Hour: job.Hour, Minute: job.Minute, Second: job.Second,
		CronExpression: job.CronExpression, CronSchedule: job.CronSchedule,
	})
}

// GetCronSche 使用调用方指定的 Cron 解析器。
func GetCronSche(expression string, parser *cron.Parser) (cron.Schedule, error) {
	return schedule.ParseCron(expression, parser)
}
