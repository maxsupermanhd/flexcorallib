package fcl

import (
	"context"
	"sync"
)

type WorkerPoolTask func(ctx context.Context)

type WorkerPool struct {
	lock       *sync.Mutex
	numRunners int
	wg         *sync.WaitGroup
	isClosed   bool
	ctx        context.Context
	ctxCancel  context.CancelFunc
	tasks      chan func()
}

func NewWorkerPool(ctxParent context.Context, numRunners int) *WorkerPool {
	ctx, ctxCancel := context.WithCancel(ctxParent)
	ret := &WorkerPool{
		numRunners: numRunners,
		tasks:      make(chan func(), 16),
		wg:         &sync.WaitGroup{},
		lock:       &sync.Mutex{},
		ctx:        ctx,
		ctxCancel:  ctxCancel,
	}
	for range numRunners {
		ret.wg.Go(ret.runner)
	}
	return ret
}

// task gets ran when returned true
// false when no room in queue or closed
func (wp *WorkerPool) SubmitBackground(task WorkerPoolTask) bool {
	wp.lock.Lock()
	if wp.isClosed {
		wp.lock.Unlock()
		return false
	}
	select {
	case wp.tasks <- func() {
		task(wp.ctx)
	}:
		wp.lock.Unlock()
		return true
	default:
		wp.lock.Unlock()
		return false
	}
}

// task gets ran when returned true
// false when no room in queue or closed
func (wp *WorkerPool) SubmitAndWait(task WorkerPoolTask) bool {
	var done sync.WaitGroup
	done.Add(1)
	submitted := false
	wp.lock.Lock()
	if wp.isClosed {
		wp.lock.Unlock()
		return false
	}
	select {
	case wp.tasks <- func() {
		task(wp.ctx)
		done.Done()
	}:
		submitted = true
	default:
	}
	wp.lock.Unlock()
	if submitted {
		done.Wait()
	}
	return submitted
}

func (wp *WorkerPool) runner() {
	for fn := range wp.tasks {
		fn()
	}
}

func (wp *WorkerPool) Close() {
	wp.lock.Lock()
	if !wp.isClosed {
		wp.isClosed = true
		close(wp.tasks)
		wp.ctxCancel()
	}
	wp.lock.Unlock()
	wp.wg.Wait()
}
