package timerx

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/yuninks/timerx/internal/testredis"
)

type failingJSON struct{}

func (failingJSON) MarshalJSON() ([]byte, error) { panic("编码失败") }

func TestOnceEncoderPanicAllowsClose(t *testing.T) {
	ctx := context.Background()
	prefix := t.Name()
	client := testredis.Client(t, prefix)
	o, err := InitOnce(ctx, client, prefix, nil, WithAllowNilFunc(true))
	require.NoError(t, err)
	require.Panics(t, func() { _ = o.Save(ctx, "t", "job", time.Hour, failingJSON{}) })
	done := make(chan struct{})
	go func() { o.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("编码异常后关闭阻塞")
	}
	require.ErrorIs(t, o.Save(ctx, "t", "job", time.Hour, nil), ErrSchedulerClosed)
	_, err = o.Get("t", "job")
	require.ErrorIs(t, err, ErrSchedulerClosed)
	require.ErrorIs(t, o.Delete("t", "job"), ErrSchedulerClosed)
}

func TestRejectRegistrationAfterStop(t *testing.T) {
	ctx := context.Background()
	prefix := t.Name()
	client := testredis.Client(t, prefix)
	callback := func(context.Context, any) error { return nil }
	c, err := NewCluster(ctx, client, prefix)
	require.NoError(t, err)
	c.Stop()
	require.ErrorIs(t, c.EveryMinute(ctx, "job", 1, callback, nil), ErrSchedulerClosed)
	require.ErrorIs(t, c.Start(), ErrSchedulerClosed)
	s := InitSingle(ctx)
	s.Stop()
	_, err = s.EveryMinute(ctx, "job", 1, callback, nil)
	require.ErrorIs(t, err, ErrSchedulerClosed)
}

type blockingPayload struct {
	entered chan struct{}
	release chan struct{}
}

func (p blockingPayload) MarshalJSON() ([]byte, error) {
	close(p.entered)
	<-p.release
	return []byte("null"), nil
}

func TestShutdownDuringEncoding(t *testing.T) {
	ctx := context.Background()
	prefix := t.Name()
	client := testredis.Client(t, prefix)
	o, err := InitOnce(ctx, client, prefix, nil, WithAllowNilFunc(true))
	require.NoError(t, err)
	payload := blockingPayload{make(chan struct{}), make(chan struct{})}
	writing := make(chan error, 1)
	go func() { writing <- o.Save(ctx, "t", "x", time.Hour, payload) }()
	<-payload.entered
	stopped := make(chan error, 1)
	go func() { stopped <- o.Shutdown(ctx) }()
	select {
	case err = <-stopped:
	case <-time.After(time.Second):
		t.Error("关闭不应等待用户编码器")
	}
	close(payload.release)
	require.NoError(t, err)
	// 已经进入编码的请求允许完成，后续请求必须被拒绝。
	require.NoError(t, <-writing)
	require.ErrorIs(t, o.Delete("t", "x"), ErrSchedulerClosed)
}
