package oncestore

import "time"

// Response 描述业务回调的重试意图，字段与根包响应类型保持一致。
type Response struct {
	Retry      bool
	DelayTime  time.Duration
	AttachData any
}

// retry 非空时写入新计划；否则 reason 非空表示进入死信，空字符串表示正常完成。
type retryDecision struct {
	retry  *saveArgs
	reason string
}

const defaultPanicRetries = 3

// 仅计算收尾动作，不修改 Redis。列表任务和普通重试共享原有的执行计数。
func (o *Store) decideRetry(member string, data payload, resp *Response, panicked bool) retryDecision {
	limit := o.policy.MaxRetries
	if panicked {
		if !o.policy.PanicRetry {
			return retryDecision{reason: "panic"}
		}
		if limit == 0 {
			limit = defaultPanicRetries
		}
		resp = &Response{Retry: true, DelayTime: time.Second}
	}
	if resp == nil || !resp.Retry {
		return retryDecision{}
	}
	data.RunCount++
	if limit > 0 && data.RunCount > limit {
		return retryDecision{reason: "retry limit"}
	}
	if data.JobType == Once {
		data.TaskTimes = []time.Time{time.Now().Add(max(resp.DelayTime, 0))}
	}
	if resp.AttachData != nil {
		data.Data = resp.AttachData
	}
	args, err := prepareSave(data.JobType, member, data.TaskTimes, data.Data, data.RunCount)
	if err != nil {
		return retryDecision{reason: err.Error()}
	}
	return retryDecision{retry: args}
}
