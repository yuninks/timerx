package oncestore

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPanicRetryPolicy(t *testing.T) {
	store := Store{}
	data := payload{JobType: Once}
	require.Equal(t, "panic", store.decideRetry("a", data, nil, true).reason)
	store.policy.PanicRetry = true
	for i := 0; i < defaultPanicRetries; i++ {
		decision := store.decideRetry("a", data, nil, true)
		require.NotNil(t, decision.retry)
		require.NoError(t, json.Unmarshal(decision.retry.data, &data))
		require.Equal(t, i+1, data.RunCount)
	}
	require.Equal(t, "retry limit", store.decideRetry("a", data, nil, true).reason)
}

func TestListRetryKeepsNextTime(t *testing.T) {
	store := Store{}
	first := time.Now().Add(time.Hour)
	next := first.Add(time.Minute)
	data := payload{JobType: List, TaskTimes: []time.Time{first, next}, Data: "旧内容", Version: "old"}
	resp := &Response{Retry: true, DelayTime: 24 * time.Hour, AttachData: "新内容"}
	decision := store.decideRetry("a", data, resp, false)
	require.NotNil(t, decision.retry)
	require.Equal(t, next, decision.retry.nextTime)
	var saved payload
	require.NoError(t, json.Unmarshal(decision.retry.data, &saved))
	require.Equal(t, "新内容", saved.Data)
	require.NotEqual(t, data.Version, saved.Version)
	require.Equal(t, 1, saved.RunCount)
	require.Equal(t, ErrRunCount.Error(), store.decideRetry("a", saved, resp, false).reason)
}
