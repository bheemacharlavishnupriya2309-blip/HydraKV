package concurrency

import (
	"errors"
	"sync"
)

var ErrPoolClosed = errors.New("worker pool is closed")

type Request struct {
	Operation string
	Key       string
	Value     string
}

type WorkerPool struct {
	requests chan Request
	wg       sync.WaitGroup
	handler  func(Request)

	mu     sync.RWMutex
	closed bool
}

func NewWorkerPool(workerCount int, handler func(Request)) *WorkerPool {
	if workerCount <= 0 {
		panic("worker count must be greater than zero")
	}

	pool := &WorkerPool{
		requests: make(chan Request, 100),
		handler:  handler,
	}

	for i := 0; i < workerCount; i++ {
		pool.wg.Add(1)

		go func() {
			defer pool.wg.Done()

			for request := range pool.requests {
				pool.handler(request)
			}
		}()
	}

	return pool
}

func (p *WorkerPool) Submit(request Request) error {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.closed {
		return ErrPoolClosed
	}

	p.requests <- request
	return nil
}

func (p *WorkerPool) Close() {
	p.mu.Lock()

	if p.closed {
		p.mu.Unlock()
		return
	}

	p.closed = true
	close(p.requests)

	p.mu.Unlock()

	p.wg.Wait()
}
