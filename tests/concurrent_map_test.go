package tests

import (
	"fmt"
	"sync"
	"testing"

	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/internal/concurrency"
)

func TestConcurrentMapBasicOperations(t *testing.T) {
	m := concurrency.NewConcurrentMap()

	m.Put("name", "Vishnu")

	value, ok := m.Get("name")

	if !ok || value != "Vishnu" {
		t.Fatal("Get operation failed")
	}

	m.Delete("name")

	_, ok = m.Get("name")

	if ok {
		t.Fatal("Delete operation failed")
	}

	if m.Size() != 0 {
		t.Fatal("Size operation failed")
	}
}

func TestConcurrentMapGoroutines(t *testing.T) {
	m := concurrency.NewConcurrentMap()

	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			key := fmt.Sprintf("key-%d", i)
			value := fmt.Sprintf("value-%d", i)

			m.Put(key, value)

			got, ok := m.Get(key)

			if !ok || got != value {
				t.Errorf("Incorrect value for %s", key)
			}
		}(i)
	}

	wg.Wait()

	if m.Size() != 100 {
		t.Fatalf("Expected 100 entries, got %d", m.Size())
	}
}
