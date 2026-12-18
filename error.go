package timerx

import (
	"context"
	"errors"
	"fmt"

	"github.com/yuninks/timerx/internal/oncestore"
	"github.com/yuninks/timerx/internal/schedule"
)

var (
	// ErrSchedulerClosed 表示调度器已关闭，兼容 errors.Is(err, context.Canceled)。
	ErrSchedulerClosed = fmt.Errorf("timerx: scheduler closed: %w", context.Canceled)
	// 定时器不存在
	ErrTimerNotFound = errors.New("timer not found")
	// 任务ID不能为空
	ErrTaskIdEmpty = errors.New("taskId can not be empty")
	// 每月的天数必须在0-31之间
	ErrMonthDay = schedule.ErrMonthDay
	// 小时必须在0-23之间
	ErrHour = schedule.ErrHour
	// 分钟必须在0-59之间
	ErrMinute = schedule.ErrMinute
	// 秒必须在0-59之间
	ErrSecond = schedule.ErrSecond
	// 回调函数不能为空
	ErrCallbackEmpty = errors.New("callback can not be empty")
	// 星期必须在0-6之间
	ErrWeekday = schedule.ErrWeekday
	// 创建时间不能为空
	ErrCreateTime = errors.New("create time can not be empty")
	// 基准时间不能为空
	ErrBaseTime = schedule.ErrBaseTime
	// 间隔时间必须大于0
	ErrIntervalTime = schedule.ErrIntervalTime
	// 任务Id已存在
	ErrTaskIdExists = errors.New("taskId already exists")
	// 任务已执行
	ErrTaskExecuted = errors.New("task already executed")
	// cron表达式错误
	ErrCronExpression = schedule.ErrCronExpression
	// ErrCronParser 错误
	ErrCronParser = schedule.ErrCronParser
	// ExecuteTime 错误
	ErrExecuteTime = schedule.ErrExecuteTime
	// RunCount 错误
	ErrRunCount = oncestore.ErrRunCount
	// DelayTime 错误
	ErrDelayTime = oncestore.ErrDelayTime
	// 任务已存在
	ErrTaskExists = oncestore.ErrTaskExists
)
