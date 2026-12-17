# timerx 压测工具

[内部拆包对比](packages/report.md) · [前一轮重构对比](refactor/report.md) · [原压测报告](report.md) · [逐轮 CSV](results/summary.csv) · [原始结果](results/) · [Go 源码](../cmd/timerxbench/main.go)

在仓库根目录运行。请使用专用测试 Redis，版本至少 6.2。脚本会创建真实任务、分布式锁和队列，结束时会在各主节点执行 SCAN，检查并用 UNLINK 清理本次随机 UUID 前缀下的键。不会清空数据库。强制终止进程可能留下键。压测期间其他业务会受到 CPU、网络和内存竞争影响。

## 单场景

Windows PowerShell 和 Linux 均可直接执行以下示例，将地址替换为测试服务。单地址选择普通 Redis，多个逗号分隔的地址选择 Redis Cluster。密码通过环境变量 `TIMERXBENCH_PASSWORD` 传入。当前工具使用默认用户、DB 0 和非 TLS 连接。

```sh
go run ./cmd/timerxbench -h
go run ./cmd/timerxbench -addr 127.0.0.1:26488 -n 10000 -out burst.json
go run ./cmd/timerxbench -addr 127.0.0.1:26488 -rate 1000 -n 10000 -work 10ms -tick 20ms -out paced.json
go run ./cmd/timerxbench -addr 127.0.0.1:26488 -mode cluster -n 10000 -instances 2 -out periodic.json
go run ./cmd/timerxbench -addr 127.0.0.1:27481,127.0.0.1:27482,127.0.0.1:27483 -shards 3 -n 10000 -out shards.json
```

| 参数 | 默认值 | 含义 |
|---|---:|---|
| `-mode` | once | once 使用 SaveByTime。cluster 用 EveryHour 注册，观察一次集中触发。两种模式均可连接单节点或集群 |
| `-n` / `-rate` | 10000 / 0 | 唯一任务数和每秒计划到期数。0 表示同时到期。匀速模式仅支持 Once，按毫秒安排到期时间 |
| `-work` | 0 | 回调等待时间，用于模拟阻塞型业务。不会模拟实际 CPU、数据库或网络操作 |
| `-instances` / `-shards` | 1 / 1 | 同进程调度器实例数和每实例逻辑分片数。共享一个 Redis 客户端 |
| `-workers` / `-batch` | 100 / 100 | 每实例每分片最大回调并发、单批转移量 |
| `-tick` | 200ms | 调度扫描周期 |
| `-writers` | 16 | Once 预写并发数 |
| `-lead` | 5s | 预装载窗口，向上对齐至下一整秒。若到期前计划数未达 n 则该轮失败，应加长窗口 |
| `-timeout` | 1m | 最后一个计划时间之后的等待上限。超时后仍尝试优雅关闭 |
| `-keep` | false | 保留本轮 Redis 数据以供检查 |
| `-out` | 标准输出 | 写入 JSON 文件，父目录须存在。指定现有文件会覆盖它 |

## 复现报告

Linux 或 WSL 下使用 Bash、Go 1.24+ 和 Python 3.9+ 标准库。先准备独立的 Redis 单机和集群。集群各节点公布的地址须能从压测机访问。每轮会用新的前缀，实际落到的主节点可能不同。

```bash
export SINGLE=127.0.0.1:26488
export CLUSTER=127.0.0.1:27481,127.0.0.1:27482,127.0.0.1:27483
export OUT=bench/run-$(date +%Y%m%d-%H%M%S)
export ROUNDS=2
bash bench/run.sh
bash bench/extended.sh
python3 bench/summarize.py "$OUT" --rounds "$ROUNDS" --extended
python3 bench/chart.py "$OUT"
```

基础脚本串行执行 8 个场景，每个场景默认重复两轮。扩展脚本依次执行 10 万集中到期和 60 秒匀速到期。仅运行基础脚本时，汇总命令去掉 `--extended`。图表取基础场景首轮每 100ms 的采样点，输出 comparison.svg。

## 结果口径

- 退出码非零表示配置、环境、超时、预装载、清理或业务计数校验失败。先看命令退出码，再看 JSON。CSV 的 valid 仅复核任务数与异常计数，无法代替进程退出码。
- Config 中的 Duration 字段是纳秒，DueAt 使用 UTC。SetupMS 包含实例创建、写入或注册、等待 ZSET 达到预期数量。FinishMS 从首个计划时间到最后一个唯一回调返回前的采样点。Throughput 为完成数除以这段秒数，不含预写和关闭阶段，也不等于 ACK 速率。
- StartDelayMS 与 EndDelayMS 以各任务计划时间为原点，分别测至回调开始与模拟工作结束。按成功的唯一 ID 计算最近秩 P50/P95/P99 和最大值。完成后额外观察至少 1 秒，再执行 Shutdown。统计期限外的重复投递不在结果内。
- Samples 中 Due 是已到期 ZSET 数，Ready 是就绪列表长度，Completed 是累计完成数。PeakBacklog 取同轮采样 Due 加 Ready 的最大值，不含处理中任务。采样跨键、跨分片并非原子快照，可能遗漏短峰值。
- Remaining 是异常残留检查值，包含未清空的处理、就绪和死信键数、Once 数据键数以及待处理 ZSET 成员数。周期任务只检查已经到期的成员，下一小时的计划属于正常状态。该指标用于判零，不能当作未执行任务数。
- ElectionEvents 记录竞选锁被其他实例占用或关闭时取消的预期事件。LogErrors 为其余通过 timerx Logger 上报的错误。依赖直接写到标准错误的日志需另外检查。

