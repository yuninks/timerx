package keys

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestQueueProtocol(t *testing.T) {
	k := New(ShardPrefix("shop", 1, 3), "once")
	const base = "timer:{shop:shard:3:1}:once_"
	require.Equal(t, []string{base + "processing:a", base + "processing:a:receipts", base + "processing:a:leases", base + "list"}, k.AckKeys("a"))
	require.Equal(t, base+"processing:a:incoming", k.Incoming("a"))
	require.Equal(t, base+"lock:", k.LockPrefix)
	require.Equal(t, "timer:{shop}:cluster_lock_task_", New(ShardPrefix("shop", 0, 1), "cluster").LockPrefix)
}
