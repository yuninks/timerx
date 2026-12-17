package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/yuninks/timerx"
)

type config struct {
	Addr, Mode                                              string
	Tasks, Rate, Instances, Shards, Workers, Batch, Writers int
	Lead, Work, Tick, Timeout                               time.Duration
	Keep                                                    bool
}

type quantiles struct{ P50, P95, P99, Max float64 }

type sample struct {
	ElapsedMS  int64
	Due, Ready int64
	Completed  int
}

type report struct {
	Config                         config
	Prefix, GoVersion              string
	DueAt                          time.Time
	Registered, Completed, Missing int
	Duplicates, Unexpected, Early  int
	Cancelled, PeakActive          int
	PerInstance                    []int
	ElectionEvents                 int64
	LogErrors                      int64
	SetupMS, FinishMS, Throughput  float64
	StartDelayMS, EndDelayMS       quantiles
	PeakBacklog, Remaining         int64
	Samples                        []sample
}

type tracker struct {
	mu              sync.Mutex
	report          *report
	seen            []bool
	starts, ends    []float64
	active          int
	last            time.Time
	logs, elections atomic.Int64
}

func (t *tracker) Infof(context.Context, string, ...any) {}

func (t *tracker) Errorf(ctx context.Context, f string, v ...any) {
	if strings.HasPrefix(f, "getLeaderLock lock.Lock err:") && len(v) == 1 {
		if e, ok := v[0].(error); ok && (errors.Is(e, redis.Nil) || errors.Is(e, context.Canceled) && ctx.Err() != nil) {
			t.elections.Add(1)
			return
		}
	}
	if t.logs.Add(1) <= 3 {
		fmt.Fprintf(os.Stderr, f+"\n", v...)
	}
}

func (c config) offset(i int) time.Duration {
	if c.Rate == 0 {
		return 0
	}
	return time.Duration(int64(i)*1000/int64(c.Rate)) * time.Millisecond
}

func ms(d time.Duration) float64 { return float64(d) / 1e6 }

func stats(a []float64) quantiles {
	if len(a) == 0 {
		return quantiles{}
	}
	sort.Float64s(a)
	at := func(p float64) float64 { return a[int(math.Ceil(p*float64(len(a))))-1] }
	return quantiles{at(.5), at(.95), at(.99), at(1)}
}

type consumer struct {
	t     *tracker
	index int
}

func (w consumer) Worker(ctx context.Context, _ timerx.OnceTaskType, id string, _ any) *timerx.OnceWorkerResp {
	w.execute(ctx, id)
	return nil
}

func (w consumer) execute(ctx context.Context, id string) {
	started := time.Now()
	t := w.t
	r := t.report
	i, err := strconv.Atoi(id)
	t.mu.Lock()
	if err != nil || i < 0 || i >= len(t.seen) {
		r.Unexpected++
		t.mu.Unlock()
		return
	}
	if t.seen[i] {
		r.Duplicates++
		t.mu.Unlock()
		return
	}
	t.seen[i] = true
	t.active++
	r.PeakActive = max(t.active, r.PeakActive)
	t.mu.Unlock()
	if r.Config.Work > 0 {
		select {
		case <-ctx.Done():
		case <-time.After(r.Config.Work):
		}
	}
	end := time.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	t.active--
	if ctx.Err() != nil {
		r.Cancelled++
		return
	}
	due := r.DueAt.Add(r.Config.offset(i))
	if started.Before(due) {
		r.Early++
	}
	t.starts = append(t.starts, ms(started.Sub(due)))
	t.ends = append(t.ends, ms(end.Sub(due)))
	if end.After(t.last) {
		t.last = end
	}
	r.Completed++
	r.PerInstance[w.index]++
}

type scheduler interface{ Shutdown(context.Context) error }

func setup(ctx context.Context, db redis.UniversalClient, t *tracker, all *[]scheduler) error {
	r := t.report
	c := r.Config
	opts := []timerx.Option{timerx.WithLogger(t), timerx.WithLocation(time.UTC), timerx.WithShards(c.Shards), timerx.WithScheduleInterval(c.Tick), timerx.WithBatchSize(c.Batch), timerx.WithMaxWorkers(c.Workers)}
	for j := 0; j < c.Instances; j++ {
		w := consumer{t, j}
		if c.Mode == "once" {
			o, err := timerx.InitOnce(ctx, db, r.Prefix, w, opts...)
			if err != nil {
				return err
			}
			*all = append(*all, o)
			continue
		}
		cl, err := timerx.NewCluster(ctx, db, r.Prefix, opts...)
		if err != nil {
			return err
		}
		*all = append(*all, cl)
		for i := range c.Tasks {
			id := strconv.Itoa(i)
			err = cl.EveryHour(ctx, id, r.DueAt.Minute(), r.DueAt.Second(), func(ctx context.Context, _ any) error { w.execute(ctx, id); return nil }, nil)
			if err != nil {
				return err
			}
		}
		if err = cl.Start(); err != nil {
			return err
		}
	}
	if c.Mode == "once" {
		o := (*all)[0].(*timerx.Once)
		var next atomic.Int64
		var wg sync.WaitGroup
		failures := make(chan error, 1)
		for range c.Writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					i := int(next.Add(1) - 1)
					if i >= c.Tasks {
						return
					}
					if err := o.SaveByTime(ctx, "bench", strconv.Itoa(i), r.DueAt.Add(c.offset(i)), nil); err != nil {
						select {
						case failures <- err:
						default:
						}
						return
					}
				}
			}()
		}
		wg.Wait()
		select {
		case err := <-failures:
			return err
		default:
		}
	}
	return nil
}

func key(r *report, i int) string {
	prefix := r.Prefix
	if r.Config.Shards > 1 {
		prefix += fmt.Sprintf(":shard:%d:%d", r.Config.Shards, i)
	}
	return "timer:{" + prefix + "}:" + r.Config.Mode
}

func observe(ctx context.Context, db redis.UniversalClient, t *tracker) error {
	r := t.report
	c := r.Config
	started := time.Now()
	r.DueAt = started.UTC().Add(c.Lead).Truncate(time.Second).Add(time.Second)
	var all []scheduler
	defer func() {
		var wg sync.WaitGroup
		for _, s := range all {
			wg.Add(1)
			go func() {
				defer wg.Done()
				stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				if err := s.Shutdown(stop); err != nil {
					t.Errorf(ctx, "shutdown: %v", err)
				}
			}()
		}
		wg.Wait()
	}()
	if err := setup(ctx, db, t, &all); err != nil {
		return err
	}
	// 计时前须完成预加载，避免写入耗时干扰调度结果。
	for {
		if time.Now().After(r.DueAt) {
			return errors.New("preload missed due time; increase -lead")
		}
		var n int64
		for i := range c.Shards {
			count, err := db.ZCard(ctx, key(r, i)+"_zset").Result()
			if err != nil {
				return err
			}
			n += count
		}
		r.Registered = int(n)
		if n == int64(c.Tasks) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	r.SetupMS = ms(time.Since(started))
	time.Sleep(time.Until(r.DueAt))
	deadline := r.DueAt.Add(c.offset(c.Tasks-1) + c.Timeout)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	var completeAt time.Time
	for {
		now := time.Now()
		p := db.Pipeline()
		var due, ready []*redis.IntCmd
		for i := range c.Shards {
			k := key(r, i)
			due = append(due, p.ZCount(ctx, k+"_zset", "-inf", strconv.FormatInt(now.UnixMilli(), 10)))
			ready = append(ready, p.LLen(ctx, k+"_list"))
		}
		if _, err := p.Exec(ctx); err != nil {
			return err
		}
		s := sample{ElapsedMS: now.Sub(r.DueAt).Milliseconds()}
		for i := range c.Shards {
			s.Due += due[i].Val()
			s.Ready += ready[i].Val()
		}
		t.mu.Lock()
		s.Completed = r.Completed
		t.mu.Unlock()
		r.Samples = append(r.Samples, s)
		r.PeakBacklog = max(r.PeakBacklog, s.Due+s.Ready)
		if s.Completed == c.Tasks {
			if completeAt.IsZero() {
				completeAt = now
			}
			if now.Sub(completeAt) >= time.Second {
				return nil
			}
		} else if now.After(deadline) {
			return errors.New("completion timeout")
		}
		<-ticker.C
	}
}

// 仅检查此次运行的随机命名空间，遍历全部主节点并核对残留凭据。
func inspect(ctx context.Context, db redis.UniversalClient, r *report) error {
	var remaining atomic.Int64
	scan := func(ctx context.Context, node *redis.Client) error {
		var keys []string
		var cursor uint64
		for {
			batch, next, err := node.Scan(ctx, cursor, "timer:{"+r.Prefix+"*", 1000).Result()
			if err != nil {
				return err
			}
			keys = append(keys, batch...)
			cursor = next
			if cursor == 0 {
				break
			}
		}
		p := node.Pipeline()
		for _, k := range keys {
			_, suffix, ok := strings.Cut(k, "}:")
			if !ok {
				continue
			}
			if strings.HasPrefix(suffix, r.Config.Mode+"_processing:") || strings.HasPrefix(suffix, r.Config.Mode+"_list") || strings.HasPrefix(suffix, "once_data:") {
				remaining.Add(1)
			}
			if suffix == r.Config.Mode+"_zset" {
				maxScore := "+inf"
				if r.Config.Mode == "cluster" {
					maxScore = strconv.FormatInt(time.Now().UnixMilli(), 10)
				}
				n, err := node.ZCount(ctx, k, "-inf", maxScore).Result()
				if err != nil {
					return err
				}
				remaining.Add(n)
			}
			if !r.Config.Keep {
				p.Unlink(ctx, k)
			}
		}
		_, err := p.Exec(ctx)
		return err
	}
	var err error
	switch client := db.(type) {
	case *redis.ClusterClient:
		err = client.ForEachMaster(ctx, scan)
	case *redis.Client:
		err = scan(ctx, client)
	}
	r.Remaining = remaining.Load()
	return err
}

func (c config) validate() error {
	switch {
	case c.Tasks < 1 || c.Tasks > 10_000_000:
		return errors.New("任务数应在 1 到 10000000 之间")
	case c.Writers < 1 || c.Instances < 1 || c.Batch < 1 || c.Workers < 1 || c.Shards < 1:
		return errors.New("写入并发、实例数、批量大小、工作协程数和分片数都必须为正")
	case c.Rate < 0 || c.Work < 0:
		return errors.New("投递速率和回调耗时不能为负")
	case c.Timeout <= 0 || c.Lead <= 0 || c.Tick < time.Millisecond:
		return errors.New("超时和预留时间必须为正，调度间隔至少为 1ms")
	case c.Addr == "":
		return errors.New("缺少 Redis 地址")
	case c.Mode != "once" && c.Mode != "cluster":
		return errors.New("模式必须为 once 或 cluster")
	case c.Mode == "cluster" && (c.Rate != 0 || c.Lead+c.Timeout >= 59*time.Minute):
		return errors.New("cluster 模式要求 rate=0 且 lead+timeout 小于 59 分钟")
	}
	return nil
}

func run(c config) (*report, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}

	ctx := context.Background()
	db := redis.NewUniversalClient(&redis.UniversalOptions{Addrs: strings.Split(c.Addr, ","), Password: os.Getenv("TIMERXBENCH_PASSWORD"), PoolSize: max(32, c.Instances*c.Shards+16)})
	defer db.Close()
	if err := db.Ping(ctx).Err(); err != nil {
		return nil, err
	}
	r := &report{Config: c, Prefix: "bench-" + uuid.NewString(), GoVersion: runtime.Version(), PerInstance: make([]int, c.Instances)}
	t := &tracker{report: r, seen: make([]bool, c.Tasks)}
	err := observe(ctx, db, t)
	err = errors.Join(err, inspect(ctx, db, r))
	t.mu.Lock()
	defer t.mu.Unlock()
	r.ElectionEvents = t.elections.Load()
	r.LogErrors = t.logs.Load()
	r.Missing = c.Tasks - r.Completed
	r.StartDelayMS = stats(t.starts)
	r.EndDelayMS = stats(t.ends)
	if t.last.After(r.DueAt) {
		r.FinishMS = ms(t.last.Sub(r.DueAt))
		r.Throughput = float64(r.Completed) * 1000 / r.FinishMS
	}
	if r.Missing+r.Duplicates+r.Unexpected+r.Early+r.Cancelled > 0 || r.Remaining != 0 || r.LogErrors > 0 {
		err = errors.Join(err, errors.New("validation failed; see JSON counters"))
	}
	return r, err
}

func main() {
	var c config
	flag.StringVar(&c.Addr, "addr", "", "dedicated Redis host:port or comma-separated cluster seeds")
	flag.StringVar(&c.Mode, "mode", "once", "once (preloaded) or cluster (one hourly occurrence)")
	flag.IntVar(&c.Tasks, "n", 10000, "unique task count")
	flag.IntVar(&c.Rate, "rate", 0, "Once due tasks/s, 0 for simultaneous burst")
	flag.IntVar(&c.Instances, "instances", 1, "scheduler instances sharing one process and client")
	flag.IntVar(&c.Shards, "shards", 1, "timerx hash tags")
	flag.IntVar(&c.Workers, "workers", 100, "workers per instance per shard")
	flag.IntVar(&c.Batch, "batch", 100, "dispatch batch size")
	flag.IntVar(&c.Writers, "writers", 16, "Once preload concurrency")
	flag.DurationVar(&c.Lead, "lead", 5*time.Second, "preload window before first due time")
	flag.DurationVar(&c.Work, "work", 0, "simulated callback duration")
	flag.DurationVar(&c.Tick, "tick", 200*time.Millisecond, "scheduler interval")
	flag.DurationVar(&c.Timeout, "timeout", time.Minute, "maximum wait after final due time")
	flag.BoolVar(&c.Keep, "keep", false, "keep isolated run keys after inspection")
	out := flag.String("out", "", "JSON output path (default stdout)")
	flag.Parse()
	r, err := run(c)
	if r != nil {
		b, e := json.MarshalIndent(r, "", "  ")
		if e == nil {
			if *out == "" {
				fmt.Println(string(b))
			} else {
				e = os.WriteFile(*out, append(b, '\n'), 0644)
			}
		}
		err = errors.Join(err, e)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
