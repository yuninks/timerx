package priority

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/yuninks/timerx/logger"
)

//go:embed priority.lua
var priorityScript string

// Priority 在多版本部署场景判断当前实例是否具有最高优先级。
type Priority struct {
	ctx        context.Context    // 上下文
	cancel     context.CancelFunc // 取消函数
	priority   int64              // 优先级
	redis      redis.UniversalClient
	redisKey   string
	logger     logger.Logger // 日志
	expireTime time.Duration // 过期时间

	setInterval time.Duration // 尝试set的间隔
	getInterval time.Duration // 尝试get的间隔

	wg sync.WaitGroup

	isLatest  bool         // 是否是最新版本
	latestMux sync.RWMutex // 最新版本锁

	instanceID string // 实例ID
}

func InitPriority(ctx context.Context, re redis.UniversalClient, keyPrefix string, priority int64, opts ...Option) (*Priority, error) {
	if re == nil {
		return nil, errors.New("redis is nil")
	}

	conf := newOptions(opts...)

	ctx, cancel := context.WithCancel(ctx)

	pro := &Priority{
		ctx:         ctx,
		cancel:      cancel,
		priority:    priority,
		redis:       re,
		logger:      conf.logger,
		redisKey:    fmt.Sprintf("timer:{%s}:priority_%s", keyPrefix, conf.source),
		expireTime:  conf.expireTime,
		setInterval: conf.updateInterval,
		getInterval: conf.getInterval,
		instanceID:  conf.instanceID,
	}

	pro.startDaemon()

	return pro, nil
}

func (p *Priority) Close() {
	if p.cancel != nil {
		p.cancel()
	}
	p.wg.Wait()
}

// 守护进程
func (p *Priority) startDaemon() {
	// 启动更新缓存
	p.wg.Add(1)
	go p.runUpdateLoop()

	p.wg.Add(1)
	go p.getLatestLoop()
}

func (p *Priority) runUpdateLoop() {
	defer p.wg.Done()

	// 立即尝试设置一次优先级
	if _, err := p.setPriority(); err != nil {
		p.logger.Errorf(p.ctx, "Initial priority set failed: %v", err)
	}

	ticker := time.NewTicker(p.setInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if _, err := p.setPriority(); err != nil {
				p.logger.Errorf(p.ctx, "Priority update failed: %v", err)
			}
		case <-p.ctx.Done():
			return
		}
	}
}

func (p *Priority) getLatestLoop() {
	defer p.wg.Done()

	if err := p.getLatest(); err != nil {
		p.logger.Errorf(p.ctx, "Priority update failed: %v", err)
	}

	ticker := time.NewTicker(p.getInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := p.getLatest(); err != nil {
				p.logger.Errorf(p.ctx, "Priority update failed: %v", err)
			}
		case <-p.ctx.Done():
			return
		}
	}
}

func (p *Priority) IsLatest(ctx context.Context) bool {
	p.latestMux.RLock()
	defer p.latestMux.RUnlock()

	return p.isLatest
}

func (p *Priority) setPriority() (string, error) {

	newPriorityStr := strconv.FormatInt(p.priority, 10)

	result, err := p.redis.Eval(p.ctx, priorityScript, []string{p.redisKey}, newPriorityStr, p.expireTime.Seconds()).Result()
	if err != nil {
		p.logger.Errorf(p.ctx, "Priority update err:%s", err.Error())
		return "", err
	}

	// 解析结果
	if resultMap, ok := result.([]any); ok && len(resultMap) == 1 {
		resultStr, ok := resultMap[0].(string)
		if !ok {
			return "", fmt.Errorf("script unexpected result type: %T", resultMap[0])
		}
		return resultStr, nil
	}

	return "", fmt.Errorf("script error: %v", result)
}

func (p *Priority) getLatest() error {
	// 查询Redis获取当前最高优先级
	currentPriority, err := p.getCurrentPriority()

	p.logger.Infof(p.ctx, "Priority getLatest currentPriority:%d p.priority:%d err:%+v", currentPriority, p.priority, err)

	if err != nil {
		p.logger.Errorf(p.ctx, "Priority getLatest getCurrentPriority err:%s", err.Error())
		return err
	}
	p.latestMux.Lock()
	p.isLatest = currentPriority <= p.priority
	p.latestMux.Unlock()

	return nil
}

func (p *Priority) getCurrentPriority() (int64, error) {
	result, err := p.redis.Get(p.ctx, p.redisKey).Result()
	if err != nil {
		if err == redis.Nil {
			// Key不存在，返回0作为默认值
			return 0, nil
		}
		return 0, err
	}

	priority, err := strconv.ParseInt(result, 10, 64)
	if err != nil {
		return 0, err
	}

	return priority, nil
}

// ForceRefresh 强制刷新优先级，用于紧急情况
func (p *Priority) ForceRefresh() error {
	_, err := p.setPriority()
	if err != nil {
		p.logger.Errorf(p.ctx, "Priority ForceRefresh setPriority err:%s", err.Error())
		return err
	}
	err = p.getLatest()
	if err != nil {
		p.logger.Errorf(p.ctx, "Priority ForceRefresh getLatest err:%s", err.Error())
		return err
	}

	return nil
}

// GetCurrentMaxPriority 获取当前系统中的最大优先级
func (p *Priority) GetCurrentMaxPriority(ctx context.Context) (int64, error) {
	return p.getCurrentPriority()
}
