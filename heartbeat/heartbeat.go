package heartbeat

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/yuninks/timerx/leader"
	"github.com/yuninks/timerx/logger"
	"github.com/yuninks/timerx/priority"
)

// 心跳
// 作用：上报实例最新存活状态,清理过期实例
// 依赖：leader priority

type HeartBeat struct {
	ctx    context.Context
	cancel context.CancelFunc

	redis  redis.UniversalClient
	logger logger.Logger

	priority *priority.Priority // (允许nil)全局优先级
	leader   *leader.Leader     // (允许nil)领导

	heartbeatKey string // 心跳Key 有序集合
	instanceID   string // 实例ID

	wg sync.WaitGroup
}

func InitHeartBeat(ctx context.Context, ref redis.UniversalClient, keyPrefix string, opts ...Option) (*HeartBeat, error) {
	if ref == nil {
		return nil, errors.New("redis is nil")
	}

	op := newOptions(opts...)

	ctx, cancel := context.WithCancel(ctx)

	l := &HeartBeat{
		ctx:    ctx,
		cancel: cancel,

		heartbeatKey: fmt.Sprintf("timer:{%s}:heartbeat_%s", keyPrefix, op.source),

		priority:   op.priority,
		redis:      ref,
		logger:     op.logger,
		leader:     op.leader,
		instanceID: op.instanceID,
	}

	l.logger.Infof(l.ctx, "InitHeartBeat InstanceId %s lockKey:%s", l.instanceID, l.heartbeatKey)

	l.startDaemon()

	return l, nil
}

func (h *HeartBeat) Close() {
	h.cleanHeartbeat(true)
	h.cancel()
	h.wg.Wait()
}

func (h *HeartBeat) startDaemon() {
	h.wg.Add(1)
	go h.heartbeatLoop()

	h.wg.Add(1)
	go h.cleanHeartbeatLoop()
}

// 心跳上报
// 需要确定当前存活的实例&当前实例是否是领导
func (h *HeartBeat) heartbeatLoop() {
	defer h.wg.Done()

	// 先执行一次
	h.heartbeat()

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-h.ctx.Done():
			return
		case <-ticker.C:
			h.heartbeat()
		}
	}
}

// 单次心跳
func (h *HeartBeat) heartbeat() error {
	err := h.redis.ZAdd(h.ctx, h.heartbeatKey, redis.Z{
		Score:  float64(time.Now().UnixMilli()),
		Member: h.instanceID,
	}).Err()

	if err != nil {
		h.logger.Errorf(h.ctx, "heartbeat redis.ZAdd err:%v", err)
		return err
	}

	return nil
}

// 心跳清理（leader可操作）
func (h *HeartBeat) cleanHeartbeatLoop() {
	defer h.wg.Done()

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-h.ctx.Done():
			return
		case <-ticker.C:
			if h.leader != nil {
				if !h.leader.IsLeader() {
					continue
				}
			}
			h.cleanHeartbeat(false)
		}
	}
}

// 单次清理
func (h *HeartBeat) cleanHeartbeat(cleanSelf bool) error {
	// 仅移除自己
	if cleanSelf {
		return h.redis.ZRem(h.ctx, h.heartbeatKey, h.instanceID).Err()
	}

	// 移除心跳
	if err := h.redis.ZRemRangeByScore(h.ctx, h.heartbeatKey, "0", strconv.FormatInt(time.Now().Add(-15*time.Second).UnixMilli(), 10)).Err(); err != nil {
		h.logger.Errorf(h.ctx, "cleanHeartbeat ZRemRangeByScore err:%v", err)
	}

	return nil
}
