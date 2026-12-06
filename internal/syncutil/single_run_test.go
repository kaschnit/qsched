//go:build unit

package syncutil

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSingleRunner(t *testing.T) {
	t.Parallel()

	var runner SingleRunner[string]

	// Init error should not mark the key as active.
	started, err := runner.Start(t.Context(), "a", func() (func(context.Context), error) {
		return nil, errors.New("boom")
	})
	require.Error(t, err)
	assert.False(t, started)

	// First successful start for "a" launches the task.
	ctxA, cancelA := context.WithCancel(t.Context())
	defer cancelA()
	var runsA atomic.Int32
	doneA := make(chan struct{})
	started, err = runner.Start(ctxA, "a", func() (func(context.Context), error) {
		return func(ctx context.Context) {
			runsA.Add(1)
			close(doneA)
		}, nil
	})
	require.NoError(t, err)
	assert.True(t, started)

	// Even after run() returns early, a second call while ctxA is still live is a no-op.
	select {
	case <-doneA:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for key \"a\" run to finish")
	}

	started, err = runner.Start(ctxA, "a", func() (func(context.Context), error) {
		t.Fatal("init should not be called a second time while ctxA is still live")
		return nil, nil
	})
	require.NoError(t, err)
	assert.False(t, started)

	// A different key "b" gets its own task.
	ctxB, cancelB := context.WithCancel(t.Context())
	defer cancelB()
	var runsB atomic.Int32
	startedB := make(chan struct{})
	started, err = runner.Start(ctxB, "b", func() (func(context.Context), error) {
		return func(ctx context.Context) {
			runsB.Add(1)
			close(startedB)
			<-ctx.Done()
		}, nil
	})
	require.NoError(t, err)
	assert.True(t, started)

	select {
	case <-startedB:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for key \"b\" task to start")
	}
	assert.Equal(t, int32(1), runsB.Load())

	// Once ctxA is cancelled, the key is released and a cancelled ctx cannot start a new run.
	cancelA()

	started, err = runner.Start(ctxA, "a", func() (func(context.Context), error) {
		t.Fatal("init should not be called with a cancelled context")
		return nil, nil
	})
	require.ErrorIs(t, err, context.Canceled)
	assert.False(t, started)

	require.Eventually(t, func() bool {
		runner.mu.Lock()
		defer runner.mu.Unlock()
		_, exists := runner.active["a"]
		return !exists
	}, time.Second, 5*time.Millisecond)

	// With a fresh live context, "a" can be started again.
	ctxA2, cancelA2 := context.WithCancel(t.Context())
	defer cancelA2()
	startedA2 := make(chan struct{})
	started, err = runner.Start(ctxA2, "a", func() (func(context.Context), error) {
		return func(ctx context.Context) {
			runsA.Add(1)
			close(startedA2)
			<-ctx.Done()
		}, nil
	})
	require.NoError(t, err)
	assert.True(t, started)

	select {
	case <-startedA2:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for restarted key \"a\" task")
	}
	assert.Equal(t, int32(2), runsA.Load())
}
