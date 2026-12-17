package oncestore

import (
	"encoding/json"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/yuninks/timerx/internal/schedule"
)

// 数据字段名属于历史 JSON 协议。
type payload struct {
	TaskTimes []time.Time
	Data      any
	RunCount  int // 运行次数
	JobType   Kind
	Version   string `json:",omitempty"` // 每次保存都不同，用于识别执行期间任务是否被重新保存
}

type Kind string

const (
	Once = "once"
	List = "list"
)

// 保存方式
type Mode string

const (
	Overwrite Mode = "overwrite" // 覆盖
	Create    Mode = "create"    // 任务不存在才保存
	unchanged Mode = "unchanged" // 任务数据未变化才保存
)

// 待保存的任务
type saveArgs struct {
	redisKey string
	data     []byte
	nextTime time.Time
	expire   time.Duration
}

// 校验并生成待保存的数据（不访问Redis）
func prepareSave(
	kind Kind, member string,
	taskTimes []time.Time, attachData any, runCount int,
) (*saveArgs, error) {
	if len(taskTimes) == 0 {
		return nil, schedule.ErrExecuteTime
	}

	if kind == List && (runCount < 0 || len(taskTimes) <= runCount) {
		return nil, ErrRunCount
	}

	// 根据时间从小到大排序
	taskTimes = append([]time.Time(nil), taskTimes...)
	sort.Slice(taskTimes, func(i, j int) bool {
		return taskTimes[i].Before(taskTimes[j])
	})

	if taskTimes[0].IsZero() {
		return nil, schedule.ErrExecuteTime
	}

	now := time.Now()

	// 单次任务的时间已到(含延迟为0)代表立即执行；时间列表全部过期才报错
	latestTime := taskTimes[len(taskTimes)-1]
	if kind == List && latestTime.Before(now) {
		return nil, ErrDelayTime
	}

	nextTime := taskTimes[0]
	if kind == List {
		nextTime = taskTimes[runCount]
	}

	ed := payload{
		TaskTimes: taskTimes,
		Data:      attachData,
		RunCount:  runCount,
		JobType:   kind,
		Version:   uuid.NewString(),
	}
	b, err := json.Marshal(ed)
	if err != nil {
		return nil, err
	}

	// 数据保留到最后一次执行时间之后
	expiresTime := latestTime
	if expiresTime.Before(now) {
		expiresTime = now
	}

	return &saveArgs{
		redisKey: member,
		data:     b,
		nextTime: nextTime,
		expire:   expiresTime.Add(time.Minute * 30).Sub(now),
	}, nil
}
