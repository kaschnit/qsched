package syncutil

import (
	"context"
	"sync"
)

type onceEntry struct {
	ctx context.Context
}

// SingleRunner ensures at most one background task runs per key for the lifetime
// of its context, releasing the key when the context is cancelled.
type SingleRunner[T comparable] struct {
	mu     sync.Mutex
	active map[T]*onceEntry
}

// Start starts the function returned by init if there isn't a function already
// running with the same key.
func (reg *SingleRunner[T]) Start(
	ctx context.Context,
	key T,
	init func() (func(context.Context), error),
) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}

	reg.mu.Lock()
	defer reg.mu.Unlock()

	if existing, ok := reg.active[key]; ok && existing.ctx.Err() == nil {
		return false, nil
	}

	run, err := init()
	if err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}

	if reg.active == nil {
		reg.active = make(map[T]*onceEntry)
	}
	entry := &onceEntry{ctx: ctx}
	reg.active[key] = entry

	context.AfterFunc(ctx, func() {
		reg.mu.Lock()
		if reg.active[key] == entry {
			delete(reg.active, key)
		}
		reg.mu.Unlock()
	})

	go run(ctx)

	return true, nil
}
