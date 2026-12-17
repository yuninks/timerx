package schedule

import "errors"

var (
	ErrMonthDay       = errors.New("month day must be between 0 and 31")
	ErrHour           = errors.New("hour must be between 0 and 23")
	ErrMinute         = errors.New("minute must be between 0 and 59")
	ErrSecond         = errors.New("second must be between 0 and 59")
	ErrWeekday        = errors.New("weekday must be between Sunday and Saturday")
	ErrBaseTime       = errors.New("base time can not be empty")
	ErrIntervalTime   = errors.New("interval time must be greater than 0")
	ErrCronExpression = errors.New("cron expression error")
	ErrCronParser     = errors.New("cron parser error")
	ErrExecuteTime    = errors.New("execute time error")
)
