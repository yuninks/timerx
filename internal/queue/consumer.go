package queue

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

func (q *Queue) leave() {
	if q.running.Add(-1) == 0 {
		close(q.drained)
	}
}

func (q *Queue) complete(ctx context.Context, d Delivery, result Result) {
	defer q.active.Delete(d.ID)
	switch result {
	case Finalized:
		return // 收尾脚本已处理凭据，不重复确认。
	case Unknown:
		q.unknown(ctx, d)
	case Ack:
		q.finish(ctx, d, false)
	case Requeue:
		q.finish(ctx, d, true)
	}
}

// Consume 限制并发回调数，在领取前后都检查消费资格。
func (q *Queue) Consume(ctx context.Context, maxWorkers int, eligible func() bool, process Handler) {
	slots := make(chan struct{}, maxWorkers)
	// 消费循环自己占一个计数，防止最后一次领取与排空通知交错。
	q.running.Add(1)
	defer q.leave()
	for {
		select {
		case <-ctx.Done():
			return
		case <-q.drain:
			return
		default:
		}
		if !q.Ready() || !eligible() {
			sleepCtx(ctx, q.drain, 200*time.Millisecond)
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-q.drain:
			return
		case slots <- struct{}{}:
		}
		d, err := q.pop(ctx)
		if err != nil {
			<-slots
			if ctx.Err() != nil {
				return
			}
			if err != redis.Nil {
				q.logger.Errorf(ctx, "pop: %v", err)
				sleepCtx(ctx, q.drain, time.Second)
			}
			continue
		}
		select {
		case <-q.drain:
			q.complete(ctx, d, Requeue)
			<-slots
			return
		default:
		}
		if ctx.Err() != nil || !eligible() {
			q.complete(ctx, d, Requeue)
			<-slots
			continue
		}
		q.running.Add(1)
		go func() {
			defer q.leave()
			defer func() { <-slots }()
			q.complete(ctx, d, process(d))
		}()
	}
}
