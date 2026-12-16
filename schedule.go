package timerx

import (
	"errors"
	"strconv"
	"time"
)

const checkLeader = `
if redis.call('GET',KEYS[1])~=ARGV[1] then return redis.error_reply('stale leader') end
`

// Drain bursts without monopolizing Redis or delaying shutdown indefinitely.
const maxBatches = 32

func (o *Once) batchGetTasks() {
	key, token := o.leader.Lease()
	if token == "" {
		return
	}
	deadline := time.Now().Add(o.interval)
	for i := 0; i < maxBatches; i++ {
		select {
		case <-o.queue.drain:
			return
		default:
		}
		n, err := o.redis.Eval(o.ctx, checkLeader+redisNow+`
 local tasks=redis.call('ZRANGEBYSCORE',KEYS[2],'-inf',now,'LIMIT',0,ARGV[2])
 for _,task in ipairs(tasks) do
 redis.call('LPUSH',KEYS[3],task)
 redis.call('ZREM',KEYS[2],task)
 end
 return #tasks`, []string{key, o.zsetKey, o.listKey}, token, o.batchSize).Int()
		if err != nil {
			o.logger.Errorf(o.ctx, "batch dispatch: %v", err)
			return
		}
		if n < o.batchSize || time.Now().After(deadline) {
			return
		}
	}
}

// Only newly registered tasks and a new leader term require seeding.
// Never overwrite an earlier pending occurrence (including overdue work).
func (c *Cluster) seed(keys []string, token string, now time.Time) error {
	var err error
	args := []any{token}
	flush := func() bool {
		if len(args) == 1 {
			return true
		}
		err = c.redis.Eval(c.ctx, checkLeader+`
 for i=2,#ARGV,2 do
 local score=redis.call('ZSCORE',KEYS[2],ARGV[i])
 if not score or tonumber(score)>tonumber(ARGV[i+1]) then
 redis.call('ZADD',KEYS[2],ARGV[i+1],ARGV[i])
 end
 end
 return 1`, keys, args...).Err()
		if err != nil {
			return false
		}
		for i := 1; i < len(args); i += 2 {
			c.pending.Delete(args[i])
		}
		args = args[:1]
		return true
	}
	c.pending.Range(func(k, v any) bool {
		next, e := GetNextTime(now, *v.(timerStr).JobData)
		if e != nil {
			c.logger.Errorf(c.ctx, "schedule %v: %v", k, e)
			return true
		}
		args = append(args, k, next.UnixMilli())
		return len(args) < 1+2*c.batchSize || flush()
	})
	if err == nil {
		flush()
	}
	return err
}

func (c *Cluster) schedule(key, token string) error {
	keys := []string{key, c.zsetKey, c.listKey}
	deadline := time.Now().Add(c.interval)
	for i := 0; i < maxBatches; i++ {
		select {
		case <-c.queue.drain:
			return nil
		default:
		}
		// Read time and due scores in one round trip. Recheck both the term and
		// original score at commit, so an ambiguous retry cannot enqueue twice.
		rows, err := c.redis.Eval(c.ctx, checkLeader+redisNow+`
 local items=redis.call('ZRANGEBYSCORE',KEYS[2],'-inf',now,'WITHSCORES','LIMIT',0,ARGV[2])
 table.insert(items,1,tostring(now))
 return items`, keys, token, c.batchSize).StringSlice()
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return errors.New("missing server time")
		}
		ms, err := strconv.ParseInt(rows[0], 10, 64)
		if err != nil {
			return err
		}
		now := time.UnixMilli(ms).In(c.location)
		if i == 0 {
			if err = c.seed(keys, token, now); err != nil {
				return err
			}
		}
		if len(rows) == 1 {
			return nil
		}
		args := []any{token}
		for j := 1; j < len(rows); j += 2 {
			id := rows[j]
			var next int64
			if v, ok := c.workerList.Load(id); ok {
				t, e := GetNextTime(now, *v.(timerStr).JobData)
				if e != nil {
					c.logger.Errorf(c.ctx, "next %s: %v", id, e)
				} else {
					next = t.UnixMilli()
				}
			}
			args = append(args, id, rows[j+1], next)
		}
		err = c.redis.Eval(c.ctx, checkLeader+`
 for i=2,#ARGV,3 do
 local id=ARGV[i]
 if redis.call('ZSCORE',KEYS[2],id)==ARGV[i+1] then
 redis.call('LPUSH',KEYS[3],id)
 if ARGV[i+2]=='0' then redis.call('ZREM',KEYS[2],id)
 else redis.call('ZADD',KEYS[2],ARGV[i+2],id) end
 end
 end
 return 1`, keys, args...).Err()
		if err != nil {
			return err
		}
		if len(rows) < 1+2*c.batchSize || time.Now().After(deadline) {
			return nil
		}
	}
	return nil
}
