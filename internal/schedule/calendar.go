package schedule

import "time"

func calculateNextMonthTime(t time.Time, job Rule) (*time.Time, error) {
	// 尝试当月是否有这个天数
	// time.Date(2025, 2, 30, 0, 0, 0, 0, t.Location()) => 2025-03-02 00:00:00 +0800 CST 当月不足往后补
	currentMonthTime := time.Date(t.Year(), t.Month(), job.Day, job.Hour, job.Minute, job.Second, 0, t.Location())

	// 如果日期无效（比如2月30号），则调整到该月最后一天
	if currentMonthTime.Day() != job.Day {
		// 获取该月的最后一天(0日就是上个月最后一天)
		lastDay := time.Date(t.Year(), t.Month()+1, 0, 0, 0, 0, 0, t.Location()).Day()
		if job.Day > lastDay {
			currentMonthTime = time.Date(t.Year(), t.Month(), lastDay, job.Hour, job.Minute, job.Second, 0, t.Location())
		}
	}

	if currentMonthTime.After(t) {
		return &currentMonthTime, nil
	}

	// 计算下个月的同一天
	nextMonth := t.Month() + 1
	year := t.Year()
	if nextMonth > 12 {
		nextMonth = 1
		year++
	}

	nextMonthTime := time.Date(year, nextMonth, job.Day, job.Hour, job.Minute, job.Second, 0, t.Location())
	// 如果日期无效，调整到下个月的最后一天
	if nextMonthTime.Day() != job.Day {
		lastDay := time.Date(year, nextMonth+1, 0, 0, 0, 0, 0, t.Location()).Day()
		if job.Day > lastDay {
			nextMonthTime = time.Date(year, nextMonth, lastDay, job.Hour, job.Minute, job.Second, 0, t.Location())
		}
	}

	return &nextMonthTime, nil
}

func calculateNextWeekTime(t time.Time, job Rule) (*time.Time, error) {
	currentWeekday := t.Weekday()
	targetWeekday := job.Weekday

	// 计算距离目标星期几的天数
	daysToAdd := int(targetWeekday - currentWeekday)
	if daysToAdd < 0 {
		daysToAdd += 7
	}
	// 本周的目标时间
	thisWeekTime := time.Date(t.Year(), t.Month(), t.Day()+daysToAdd, job.Hour, job.Minute, job.Second, 0, t.Location())

	if thisWeekTime.After(t) {
		return &thisWeekTime, nil
	}

	// 下周的目标时间
	nextWeekTime := time.Date(t.Year(), t.Month(), t.Day()+daysToAdd+7, job.Hour, job.Minute, job.Second, 0, t.Location())
	return &nextWeekTime, nil
}

func calculateNextDayTime(t time.Time, job Rule) (*time.Time, error) {
	// 今天的目标时间
	todayTime := time.Date(t.Year(), t.Month(), t.Day(), job.Hour, job.Minute, job.Second, 0, t.Location())

	if todayTime.After(t) {
		return &todayTime, nil
	}

	// 明天的时间
	nextDayTime := time.Date(t.Year(), t.Month(), t.Day()+1, job.Hour, job.Minute, job.Second, 0, t.Location())
	return &nextDayTime, nil
}

func calculateNextHourTime(t time.Time, job Rule) (*time.Time, error) {
	// 计算当前小时的目标时间
	currentHourTime := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), job.Minute, job.Second, 0, t.Location())

	if currentHourTime.After(t) {
		return &currentHourTime, nil
	}

	// 下一个小时的时间
	nextHourTime := time.Date(t.Year(), t.Month(), t.Day(), t.Hour()+1, job.Minute, job.Second, 0, t.Location())
	return &nextHourTime, nil
}

func calculateNextMinuteTime(t time.Time, job Rule) (*time.Time, error) {
	// 计算当前分钟的目标时间

	currentMinuteTime := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), job.Second, 0, t.Location())

	if currentMinuteTime.After(t) {
		return &currentMinuteTime, nil
	}

	// 下一分钟的时间
	nextMinuteTime := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute()+1, job.Second, 0, t.Location())
	return &nextMinuteTime, nil
}

// 计算cron任务下下次执行时间
