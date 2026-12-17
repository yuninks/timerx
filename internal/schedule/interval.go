package schedule

import "time"

// 计算间隔任务下一次执行时间
// 固定基准时间，因为在不同的实例中需要对齐基准点
func calculateNextInterval(t time.Time, job Rule) (*time.Time, error) {
	if job.BaseTime.IsZero() {
		return nil, ErrBaseTime
	}
	if job.IntervalTime <= 0 {
		return nil, ErrIntervalTime
	}
	// 计算从基准时间到当前时间经过了多少个间隔
	if t.Before(job.BaseTime) {
		base := job.BaseTime
		return &base, nil
	}
	elapsed := t.Sub(job.BaseTime)
	if !job.BaseTime.Add(elapsed).Equal(t) {
		return nil, ErrIntervalTime
	}
	next := t.Add(job.IntervalTime - elapsed%job.IntervalTime)
	if next.Year() > 9999 {
		return nil, ErrIntervalTime
	}
	return &next, nil
}
