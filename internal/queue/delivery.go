package queue

// 每次领取都生成独立凭据，区分同一任务的多次投递。
type Delivery struct{ ID, Task string }

// 处理结果只描述队列的下一步动作，业务重试由一次性任务的收尾脚本负责。
type Result uint8

const (
	Requeue Result = iota
	Ack
	Finalized
	Unknown
)

// Handler 处理一次投递，并返回队列接下来应执行的动作。
type Handler func(Delivery) Result
