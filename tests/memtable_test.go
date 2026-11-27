package tests

import (
	"testing"

	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/internal/storage"
)

func TestMemTable(t *testing.T) {
	mem := storage.NewMemTable()

	mem.Put("name", "Vishnu")
	mem.Put("age", "21")
	mem.Put("course", "MTech")

	// Test GET
	value, ok := mem.Get("name")
	if !ok || value != "Vishnu" {
		t.Fatal("GET operation failed")
	}

	// Test sorted keys
	keys := mem.SortedKeys()
	expected := []string{"age", "course", "name"}

	if len(keys) != len(expected) {
		t.Fatal("Incorrect number of keys")
	}

	for i := range expected {
		if keys[i] != expected[i] {
			t.Fatal("Sorting failed")
		}
	}

	// Test DELETE
	mem.Delete("age")

	_, ok = mem.Get("age")
	if ok {
		t.Fatal("DELETE operation failed")
	}

	t.Log("MemTable test passed successfully")
}
