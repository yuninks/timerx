package timerx

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/yuninks/timerx/heartbeat"
	"github.com/yuninks/timerx/internal/keys"
	"github.com/yuninks/timerx/internal/queue"
	"github.com/yuninks/timerx/leader"
	"github.com/yuninks/timerx/priority"
)

// scheduler 管理同一业务前缀下的选主、心跳、队列和生命周期。
type scheduler struct {
	options    Options
	names      keys.Names
	mu         sync.Mutex
	started    bool
	closing    bool
	stopOnce   sync.Once
	stopped    chan struct{}
	ctx        context.Context
	cancel     context.CancelFunc
	redis      redis.UniversalClient
	instanceID string
	mode       string // cluster or once
	queue      *queue.Queue
	leader     *leader.Leader
	heartbeat  *heartbeat.HeartBeat
	priority   *priority.Priority
	daemons    sync.WaitGroup
}

func distributedOptions(prefix string, opts []Option) (Options, error) {
	cfg := newOptions(opts...)
	if err := cfg.validate(prefix); err != nil {
		return cfg, err
	}
	if cfg.priorityType == priorityTypeVersion {
		value, err := priority.PriorityByVersion(cfg.priorityVersion)
		if err != nil {
			return cfg, err
		}
		cfg.priorityVal = value
	}
	return cfg, nil
}

func (o Options) validate(prefix string) error {
	switch {
	case prefix == "":
		return errors.New("empty Redis key prefix")
	case o.interval < time.Millisecond:
		return fmt.Errorf("schedule interval %s is below 1ms", o.interval)
	case o.timeout <= 0:
		return fmt.Errorf("invalid callback timeout %s", o.timeout)
	case o.lockLimit < time.Millisecond || o.lockLimit < o.timeout:
		return fmt.Errorf("lock limit %s must be at least 1ms and cover callback timeout %s", o.lockLimit, o.timeout)
	case o.location == nil:
		return errors.New("nil scheduler location")
	case o.logger == nil:
		return errors.New("nil scheduler logger")
	}
	return nil
}

func newScheduler(parent context.Context, client redis.UniversalClient, mode, prefix string, cfg Options) *scheduler {
	ctx, cancel := context.WithCancel(parent)
	id, err := uuid.NewV7()
	if err != nil {
		cfg.logger.Errorf(ctx, "生成实例 ID 失败，改用随机 UUID: %v", err)
		id = uuid.New()
	}
	names := keys.New(prefix, mode)
	q := queue.New(client, cfg.logger, names, id.String(), cfg.lockLimit)

	return &scheduler{
		options: cfg, names: names, stopped: make(chan struct{}), ctx: ctx, cancel: cancel,
		redis: client, instanceID: id.String(), mode: mode, queue: q,
	}
}

func (s *scheduler) join() error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	var err error
	if s.options.priorityType != priorityTypeNone {
		s.priority, err = priority.InitPriority(s.ctx, s.redis, s.names.Prefix, s.options.priorityVal,
			priority.WithLogger(s.options.logger), priority.WithInstanceId(s.instanceID), priority.WithSource(s.mode))
		if err != nil {
			return err
		}
	}
	s.leader, err = leader.InitLeader(s.ctx, s.redis, s.names.Prefix,
		leader.WithLogger(s.options.logger), leader.WithPriority(s.priority),
		leader.WithInstanceId(s.instanceID), leader.WithSource(s.mode))
	if err != nil {
		return err
	}

	s.heartbeat, err = heartbeat.InitHeartBeat(s.ctx, s.redis, s.names.Prefix,
		heartbeat.WithLogger(s.options.logger), heartbeat.WithLeader(s.leader), heartbeat.WithPriority(s.priority),
		heartbeat.WithInstanceId(s.instanceID), heartbeat.WithSource(s.mode))
	return err
}

func (s *scheduler) eligible() bool {
	return s.priority == nil || s.priority.IsLatest(s.ctx)
}

func (s *scheduler) executionContext(ctx context.Context, taskID string, started time.Time) (context.Context, string) {
	id := uuid.NewString()
	member := fmt.Sprintf("tid:%s|insId:%s|uuid:%s|time:%s", taskID, s.instanceID, id, started.Format(time.RFC3339Nano))
	return withTraceID(ctx, id), member
}

// 保留业务回调通过 ctx.Value("trace_id") 读取追踪号的约定。
func withTraceID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, "trace_id", id)
}
