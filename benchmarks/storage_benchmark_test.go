package benchmarks

import (
	"fmt"
	"testing"

	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/internal/storage"
)

func BenchmarkStoragePut(b *testing.B) {
	store, err := storage.NewLSMStoreWithDir(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		key := fmt.Sprintf("key-%d", i)
		value := fmt.Sprintf("value-%d", i)

		if err := store.Put(key, value); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStorageGet(b *testing.B) {
	store, err := storage.NewLSMStoreWithDir(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()

	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("key-%d", i)
		value := fmt.Sprintf("value-%d", i)

		if err := store.Put(key, value); err != nil {
			b.Fatal(err)
		}
	}

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		key := fmt.Sprintf("key-%d", i%1000)

		if _, ok := store.Get(key); !ok {
			b.Fatalf("key %s not found", key)
		}
	}
}
func BenchmarkStorageDelete(b *testing.B) {
	store, err := storage.NewLSMStoreWithDir(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()

	for i := 0; i < b.N; i++ {
		key := fmt.Sprintf("key-%d", i)

		if err := store.Put(key, "benchmark-value"); err != nil {
			b.Fatal(err)
		}
	}

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		key := fmt.Sprintf("key-%d", i)

		if err := store.Delete(key); err != nil {
			b.Fatal(err)
		}
	}
}
func BenchmarkConcurrentStoragePut(b *testing.B) {
	store, err := storage.NewLSMStoreWithDir(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()

	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		i := 0

		for pb.Next() {
			key := fmt.Sprintf("key-%d", i)

			if err := store.Put(key, "concurrent-value"); err != nil {
				b.Error(err)
				return
			}

			i++
		}
	})
}
