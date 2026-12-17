package queue

import (
	"context"
	"time"

	"github.com/yuninks/timerx/internal/scripts"
	"github.com/yuninks/timerx/leader"
)

// 持续续约活跃凭据，回收过期凭据和未领取的暂存任务。
func (q *Queue) reconcile(ctx context.Context) {
	args := []any{q.instanceTimeout.Milliseconds(), queueRecoverBatch}
	q.active.Range(func(k, v any) bool {
		if q.limit == 0 || time.Since(v.(time.Time)) < q.limit {
			args = append(args, k)
		}
		return true
	})
	err := q.redis.Eval(ctx, scripts.Reconcile(), append(q.names.AckKeys(q.instanceID), q.names.Incoming(q.instanceID)), args...).Err()
	if err != nil {
		q.logger.Errorf(ctx, "reconcile: %v", err)
	}
}

func (q *Queue) recoverDead(ctx context.Context, election *leader.Leader) {
	ids, err := q.redis.Eval(ctx, scripts.Inactive(), []string{q.names.Instances}, q.instanceTimeout.Milliseconds()).StringSlice()
	if err != nil {
		q.logger.Errorf(ctx, "dead instances: %v", err)
		return
	}
	for _, id := range ids {
		keys := append(q.names.AckKeys(id), q.names.Instances)
		key, term := election.Lease()
		if term == "" {
			return
		}
		keys = append(keys, key, q.names.Incoming(id))
		err = q.redis.Eval(ctx, scripts.Recover(), keys, id, q.instanceTimeout.Milliseconds(), queueRecoverBatch, term).Err()
		if err != nil {
			q.logger.Errorf(ctx, "recover %s: %v", id, err)
		}
	}
}
