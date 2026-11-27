package tests

import (
	"sync"
	"testing"

	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/internal/concurrency"
)

func TestWorkerPool(t *testing.T) {
	var mu sync.Mutex
	processed := 0

	handler := func(request concurrency.Request) {
		mu.Lock()
		processed++
		mu.Unlock()
	}

	pool := concurrency.NewWorkerPool(4, handler)

	for i := 0; i < 100; i++ {
		err := pool.Submit(concurrency.Request{
			Operation: "PUT",
			Key:       "key",
			Value:     "value",
		})

		if err != nil {
			t.Fatal(err)
		}
	}

	pool.Close()

	mu.Lock()
	defer mu.Unlock()

	if processed != 100 {
		t.Fatalf("Expected 100 requests, got %d", processed)
	}
}

func TestWorkerPoolRejectsAfterClose(t *testing.T) {
	handler := func(request concurrency.Request) {}

	pool := concurrency.NewWorkerPool(2, handler)

	pool.Close()

	err := pool.Submit(concurrency.Request{
		Operation: "PUT",
		Key:       "name",
		Value:     "Priya",
	})

	if err != concurrency.ErrPoolClosed {
		t.Fatal("Expected worker pool closed error")
	}

	pool.Close()
}
