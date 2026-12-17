// Package scripts 嵌入 Redis 原子操作脚本，不依赖部署目录。
package scripts

import _ "embed"

// 脚本随程序编译，部署时不依赖工作目录。保留 EVAL 调用及原有的键与参数顺序。

//go:embed heartbeat.lua
var heartbeatScript string

// Heartbeat 返回脚本。按服务器时间更新实例心跳。
func Heartbeat() string { return heartbeatScript }

//go:embed claim.lua
var claimScript string

// Claim 返回脚本。仅当实例还活跃且暂存队首未被回收时登记凭据。返回 1 表示领取成功。
func Claim() string { return claimScript }

//go:embed finish.lua
var finishScript string

// Finish 返回脚本。只有仍持有凭据的消费者才能确认或退回任务。
func Finish() string { return finishScript }

//go:embed reconcile.lua
var reconcileScript string

// Reconcile 返回脚本。先续期活跃凭据，再回收过期和未登记的投递。第三个参数起是活跃凭据列表。
func Reconcile() string { return reconcileScript }

//go:embed inactive.lua
var inactiveScript string

// Inactive 返回脚本。每次最多取一百个疑似失活的实例。
func Inactive() string { return inactiveScript }

//go:embed recover.lua
var recoverScript string

// Recover 返回脚本。重新校验任期和心跳。兼容旧处理列表中直接保存的任务 ID。
func Recover() string { return recoverScript }

//go:embed unknown.lua
var unknownScript string

// Unknown 返回脚本。未注册任务在一分钟内多次重投仍未处理时转入死信。
func Unknown() string { return unknownScript }

//go:embed dispatch.lua
var dispatchScript string

// Dispatch 返回脚本。只有当前任期可以将到期的一次性任务移到就绪列表。
func Dispatch() string { return dispatchScript }

//go:embed seed.lua
var seedScript string

// Seed 返回脚本。从第二个参数起依次为任务 ID 和计划时间。保留更早的已有计划。
func Seed() string { return seedScript }

//go:embed due.lua
var dueScript string

// Due 返回脚本。首项返回服务器毫秒时间，其后按任务 ID 和分数成对返回。
func Due() string { return dueScript }

//go:embed advance.lua
var advanceScript string

// Advance 返回脚本。每组三项依次为任务 ID、原分数和下次时间。分数匹配才能投递，防止重放。
func Advance() string { return advanceScript }

//go:embed verify.lua
var verifyScript string

// Verify 返回脚本。锁失效返回 -1，已回收返回 0，校验成功才写执行记录。
func Verify() string { return verifyScript }

//go:embed save.lua
var saveScript string

// Save 返回脚本。仅创建模式下拒绝覆盖已有任务。数据和计划同时写入。
func Save() string { return saveScript }

//go:embed load.lua
var loadScript string

// Load 返回脚本。已重新排期时忽略旧投递。仅对仍有效的凭据延长数据寿命。
func Load() string { return loadScript }

//go:embed finalize.lua
var finalizeScript string

// Finalize 返回脚本。校验锁与版本后保存重试或删除旧数据，同时确认凭据。锁失效返回 -1，已确认返回 0。
func Finalize() string { return finalizeScript }

//go:embed renew.lua
var renewScript string

// Renew 返回脚本。仅当前持有者可续约。
func Renew() string { return renewScript }

//go:embed unlock.lua
var unlockScript string

// Unlock 返回脚本。旧持有者不得释放新持有者的锁。
func Unlock() string { return unlockScript }
