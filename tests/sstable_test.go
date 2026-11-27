package tests

import (
	"os"
	"reflect"
	"testing"

	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/internal/storage"
)

func TestSSTable(t *testing.T) {
	filename := "test_sstable.db"
	defer os.Remove(filename)

	sstable := storage.NewSSTable(filename)

	input := map[string]string{
		"name":   "Vishnu",
		"age":    "21",
		"course": "MTech",
	}

	// Write data to SSTable
	err := sstable.Write(input)
	if err != nil {
		t.Fatal(err)
	}

	// Read data from SSTable
	output, err := sstable.Read()
	if err != nil {
		t.Fatal(err)
	}

	// Compare input and output
	if !reflect.DeepEqual(input, output) {
		t.Fatal("SSTable data mismatch")
	}

	// Check that file exists
	if _, err := os.Stat(filename); err != nil {
		t.Fatal("SSTable file was not created")
	}

	t.Log("SSTable write and read test passed")
}

func TestLSMGetFromSSTable(t *testing.T) {
	store, err := storage.NewLSMStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	err = store.Put("student", "Vishnu")
	if err != nil {
		t.Fatal(err)
	}

	err = store.Flush()
	if err != nil {
		t.Fatal(err)
	}

	value, ok := store.Get("student")

	if !ok {
		t.Fatal("Key not found in SSTable")
	}

	if value != "Vishnu" {
		t.Fatalf("Expected Vishnu, got %s", value)
	}

	t.Log("SSTable lookup test passed successfully")
}
func TestMultipleSSTables(t *testing.T) {
	store, err := storage.NewLSMStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	// First flush
	if err := store.Put("name", "Vishnu"); err != nil {
		t.Fatal(err)
	}

	if err := store.Flush(); err != nil {
		t.Fatal(err)
	}

	// Second flush with updated value
	if err := store.Put("name", "Priya"); err != nil {
		t.Fatal(err)
	}

	if err := store.Flush(); err != nil {
		t.Fatal(err)
	}

	// Get should return the newest value
	value, ok := store.Get("name")

	if !ok {
		t.Fatal("Key not found")
	}

	if value != "Priya" {
		t.Fatalf("Expected Priya, got %s", value)
	}

	t.Log("Multiple SSTables test passed successfully")
}
func TestTombstone(t *testing.T) {
	store, err := storage.NewLSMStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	// Insert a key
	err = store.Put("name", "Vishnu")
	if err != nil {
		t.Fatal(err)
	}

	// Flush into SSTable
	err = store.Flush()
	if err != nil {
		t.Fatal(err)
	}

	// Delete the key
	err = store.Delete("name")
	if err != nil {
		t.Fatal(err)
	}

	// Try to retrieve the deleted key
	value, ok := store.Get("name")

	if ok {
		t.Fatalf("Expected key to be deleted, but got: %s", value)
	}

	t.Log("Tombstone test passed successfully")
}
func TestAutomaticFlush(t *testing.T) {
	store, err := storage.NewLSMStoreWithDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	// Insert three different keys
	store.Put("name", "Vishnu")
	store.Put("age", "21")
	store.Put("course", "MTech")

	// MemTable should automatically become empty
	if store.MemTableSize() != 0 {
		t.Fatal("Expected MemTable to be empty after automatic flush")
	}

	// Verify data is available from SSTable
	value, ok := store.Get("name")
	if !ok || value != "Vishnu" {
		t.Fatal("Automatic flush failed")
	}

	t.Log("Automatic flush test passed successfully")
}
func TestSSTableRecovery(t *testing.T) {
	dir := t.TempDir()

	// First database session
	store, err := storage.NewLSMStoreWithDir(dir)
	if err != nil {
		t.Fatal(err)
	}

	err = store.Put("student", "Vishnu")
	if err != nil {
		t.Fatal(err)
	}

	err = store.Flush()
	if err != nil {
		t.Fatal(err)
	}

	store.Close()

	// Restart database using the same directory
	store2, err := storage.NewLSMStoreWithDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store2.Close()

	// Retrieve data after restart
	value, ok := store2.Get("student")

	if !ok {
		t.Fatal("Key not found after restart")
	}

	if value != "Vishnu" {
		t.Fatalf("Expected Vishnu, got %s", value)
	}

	t.Log("SSTable recovery test passed successfully")
}

func TestCompaction(t *testing.T) {
	dir := t.TempDir()

	store, err := storage.NewLSMStoreWithDir(dir)
	if err != nil {
		t.Fatal(err)
	}

	// First three records create SSTable 1.
	if err := store.Put("name", "Vishnu"); err != nil {
		t.Fatal(err)
	}
	if err := store.Put("age", "21"); err != nil {
		t.Fatal(err)
	}
	if err := store.Put("course", "MTech"); err != nil {
		t.Fatal(err)
	}

	// Next three records create SSTable 2.
	if err := store.Put("name", "Priya"); err != nil {
		t.Fatal(err)
	}
	if err := store.Put("city", "Vijayawada"); err != nil {
		t.Fatal(err)
	}
	if err := store.Put("department", "CSE"); err != nil {
		t.Fatal(err)
	}

	// Run compaction.
	if err := store.Compact(); err != nil {
		t.Fatal(err)
	}

	// Verify that the latest value is preserved.
	value, ok := store.Get("name")
	if !ok || value != "Priya" {
		t.Fatalf("Expected name=Priya, got %s", value)
	}

	// Verify older records are also preserved.
	value, ok = store.Get("age")
	if !ok || value != "21" {
		t.Fatalf("Expected age=21, got %s", value)
	}

	value, ok = store.Get("city")
	if !ok || value != "Vijayawada" {
		t.Fatalf("Expected city=Vijayawada, got %s", value)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Restart the store and verify recovery.
	store, err = storage.NewLSMStoreWithDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	value, ok = store.Get("name")
	if !ok || value != "Priya" {
		t.Fatalf("Recovery failed: expected name=Priya, got %s", value)
	}

	t.Log("Compaction and recovery test passed successfully")
}
