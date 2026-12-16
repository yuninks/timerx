package timerx

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/yuninks/timerx/leader"
	"github.com/yuninks/timerx/logger"
)

const (
	queueOpTimeout    = 5 * time.Second
	queueRecoverBatch = 1000
	queuePopTimeout   = time.Second
)

// Raw BLMOVE entries (including lost responses) have no receipt. Each successful
// claim replaces the raw entry with a unique receipt, even for repeated task IDs.
type delivery struct{ id, task string }
type taskQueue struct {
	cancel context.CancelFunc
	limit  time.Duration

	redis                              redis.UniversalClient
	logger                             logger.Logger
	listKey, instancesKey              string
	processingPrefix, processingKey    string
	instanceId                         string
	heartbeatInterval, instanceTimeout time.Duration
	last                               atomic.Int64
	active                             sync.Map
	leader                             *leader.Leader
	drainOnce                          sync.Once
	drain                              chan struct{}
	stopped                            chan struct{}
	workers                            sync.WaitGroup
}

func newTaskQueue(r redis.UniversalClient, log logger.Logger, list, instances, prefix, id string) *taskQueue {
	return &taskQueue{
		redis: r, logger: log,
		listKey: list, instancesKey: instances,
		processingPrefix: prefix, processingKey: prefix + id, instanceId: id,
		heartbeatInterval: 5 * time.Second, instanceTimeout: 30 * time.Second,
		drain: make(chan struct{}), stopped: make(chan struct{}),
	}
}

func (q *taskQueue) loop(ctx context.Context, stop <-chan struct{}) {
	q.heartbeat(ctx)
	t := time.NewTicker(q.heartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		case <-t.C:
			q.heartbeat(ctx)
			q.reconcile(ctx)
			if q.leader.IsLeader() {
				q.recoverDead(ctx)
			}
		}
	}
}

func (q *taskQueue) ready() bool {
	return time.Since(time.UnixMilli(q.last.Load())) < q.instanceTimeout/2
}

const redisNow = `
redis.replicate_commands()
local t=redis.call('TIME')
local now=t[1]*1000+math.floor(t[2]/1000)
`

func (q *taskQueue) heartbeat(ctx context.Context) {
	start := time.Now()
	err := q.redis.Eval(ctx, redisNow+`return redis.call('ZADD',KEYS[1],now,ARGV[1])`, []string{q.instancesKey}, q.instanceId).Err()
	if err != nil {
		q.logger.Errorf(ctx, "heartbeat: %v", err)
		return
	}
	q.last.Store(start.UnixMilli())
}

func (q *taskQueue) keys(id string) []string {
	key := q.processingPrefix + id
	return []string{key, key + ":receipts", key + ":leases", q.listKey}
}

func (q *taskQueue) pop(ctx context.Context) (delivery, error) {
	raw, err := q.redis.BLMove(ctx, q.listKey, q.processingKey+":incoming", "RIGHT", "LEFT", queuePopTimeout).Result()
	if err != nil {
		return delivery{}, err
	}
	d := delivery{uuid.NewString(), raw}
	q.active.Store(d.id, time.Now())
	// Reconciliation may have returned the raw item before we claimed it.
	keys := append(q.keys(q.instanceId), q.instancesKey, q.processingKey+":incoming")
	n, err := q.redis.Eval(ctx, redisNow+`
 local last=redis.call('ZSCORE',KEYS[5],ARGV[4])
 if not last or now-tonumber(last)>=tonumber(ARGV[3]) or redis.call('LINDEX',KEYS[6],0)~=ARGV[1] then return 0 end
 redis.call('LPUSH',KEYS[1],ARGV[2])
 redis.call('LPOP',KEYS[6])
 redis.call('HSET',KEYS[2],ARGV[2],ARGV[1])
 redis.call('ZADD',KEYS[3],now+ARGV[3],ARGV[2])
 return 1`, keys, raw, d.id, q.instanceTimeout.Milliseconds(), q.instanceId).Int()
	if err != nil || n == 0 {
		q.active.Delete(d.id)
		if err == nil {
			err = redis.Nil
		}
		return delivery{}, err
	}
	return d, nil
}

// Only the owning receipt can remove a delivery. Scripts may append business
// state changes in the same transaction.
const releaseReceipt = `
local task=redis.call('HGET',KEYS[2],ARGV[1])
if not task then return 0 end
redis.call('LREM',KEYS[1],1,ARGV[1])
redis.call('HDEL',KEYS[2],ARGV[1])
redis.call('ZREM',KEYS[3],ARGV[1])
`

func (q *taskQueue) finish(ctx context.Context, d delivery, requeue bool) {
	defer q.active.Delete(d.id)
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), queueOpTimeout)
	defer cancel()
	err := q.redis.Eval(ctx, releaseReceipt+`
 if ARGV[2]=='1' then redis.call('LPUSH',KEYS[4],task) end
 return 1`, q.keys(q.instanceId), d.id, requeue).Err()
	if err != nil {
		q.logger.Errorf(ctx, "finish delivery %s: %v", d.id, err)
	}
}

// Renew live receipts and reclaim expired receipts even under continuous load.
// A BLMOVE whose response was lost has no receipt and can be returned immediately.
func (q *taskQueue) reconcile(ctx context.Context) {
	args := []any{q.instanceTimeout.Milliseconds(), queueRecoverBatch}
	q.active.Range(func(k, v any) bool {
		if q.limit == 0 || time.Since(v.(time.Time)) < q.limit {
			args = append(args, k)
		}
		return true
	})
	err := q.redis.Eval(ctx, redisNow+`
 for i=3,#ARGV do redis.call('ZADD',KEYS[3],'XX',now+ARGV[1],ARGV[i]) end
 local expired=redis.call('ZRANGEBYSCORE',KEYS[3],'-inf',now,'LIMIT',0,ARGV[2])
 for _,id in ipairs(expired) do
  local task=redis.call('HGET',KEYS[2],id)
  if task then
   redis.call('LREM',KEYS[1],1,id)
   redis.call('HDEL',KEYS[2],id)
   redis.call('RPUSH',KEYS[4],task)
  end
  redis.call('ZREM',KEYS[3],id)
 end
 for i=1,tonumber(ARGV[2]) do
  if not redis.call('RPOPLPUSH',KEYS[5],KEYS[4]) then break end
 end
 return 1`, append(q.keys(q.instanceId), q.processingKey+":incoming"), args...).Err()
	if err != nil {
		q.logger.Errorf(ctx, "reconcile: %v", err)
	}
}

func (q *taskQueue) recoverDead(ctx context.Context) {
	ids, err := q.redis.Eval(ctx, redisNow+`return redis.call('ZRANGEBYSCORE',KEYS[1],0,now-ARGV[1],'LIMIT',0,100)`, []string{q.instancesKey}, q.instanceTimeout.Milliseconds()).StringSlice()
	if err != nil {
		q.logger.Errorf(ctx, "dead instances: %v", err)
		return
	}
	for _, id := range ids {
		keys := append(q.keys(id), q.instancesKey)
		key, term := q.leader.Lease()
		if term == "" {
			return
		}
		keys = append(keys, key, q.processingPrefix+id+":incoming")
		err = q.redis.Eval(ctx, redisNow+`
 if redis.call('GET',KEYS[6])~=ARGV[4] then return 0 end
 local last=redis.call('ZSCORE',KEYS[5],ARGV[1])
 if not last or tonumber(last)>now-ARGV[2] then return 0 end
 for i=1,tonumber(ARGV[3]) do
  local id=redis.call('RPOP',KEYS[1])
  if not id then break end
  local task=redis.call('HGET',KEYS[2],id) or id
  redis.call('HDEL',KEYS[2],id)
  redis.call('ZREM',KEYS[3],id)
  redis.call('RPUSH',KEYS[4],task)
 end
 for i=1,tonumber(ARGV[3]) do
  if not redis.call('RPOPLPUSH',KEYS[7],KEYS[4]) then break end
 end
 if redis.call('LLEN',KEYS[1])==0 and redis.call('LLEN',KEYS[7])==0 then
  redis.call('ZREM',KEYS[5],ARGV[1])
  redis.call('DEL',KEYS[2],KEYS[3])
 end
 return 1`, keys, id, q.instanceTimeout.Milliseconds(), queueRecoverBatch, term).Err()
		if err != nil {
			q.logger.Errorf(ctx, "recover %s: %v", id, err)
		}
	}
}

func sleepCtx(ctx context.Context, stop <-chan struct{}, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-stop:
		return false
	case <-t.C:
		return true
	}
}

// Unregistered callbacks may appear during rolling deployment. Bound the
// retries per task and preserve unhandled entries for operator inspection.
func (q *taskQueue) unknown(parent context.Context, d delivery) {
	defer q.active.Delete(d.id)
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), queueOpTimeout)
	defer cancel()
	keys := append(q.keys(q.instanceId), q.listKey+":unknown:"+d.task, q.listKey+":dead")
	n, err := q.redis.Eval(ctx, `
 local item=redis.call('HGET',KEYS[2],ARGV[1])
 if not item then return 0 end
 local n=redis.call('INCR',KEYS[5])
 redis.call('EXPIRE',KEYS[5],60)
 if n>=10 then redis.call('LPUSH',KEYS[6],item)
 else redis.call('LPUSH',KEYS[4],item) end
 `+releaseReceipt+`return n`, keys, d.id).Int()
	if err != nil || n >= 10 {
		q.logger.Errorf(ctx, "unknown task %s attempts=%d: %v", d.task, n, err)
	}
}
