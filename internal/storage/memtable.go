package storage

import (
	"sort"
	"sync"
)

type MemTable struct {
	data map[string]string
	mu   sync.RWMutex
}

func NewMemTable() *MemTable {
	return &MemTable{
		data: make(map[string]string),
	}
}

func (m *MemTable) Put(key, value string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.data[key] = value
}

func (m *MemTable) Get(key string) (string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	value, ok := m.data[key]
	return value, ok
}

func (m *MemTable) Delete(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.data, key)
}

func (m *MemTable) SortedKeys() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	keys := make([]string, 0, len(m.data))

	for key := range m.data {
		keys = append(keys, key)
	}

	sort.Strings(keys)

	return keys
}

func (m *MemTable) Size() int {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return len(m.data)
}

const TombstoneValue = "\x00HYDRAKV_TOMBSTONE\x00"

func (m *MemTable) apply(entry LogEntry) {
	switch entry.Operation {
	case "PUT":
		m.Put(entry.Key, entry.Value)
	case "DELETE":
		m.Delete(entry.Key)
	}
}
func (m *MemTable) Snapshot() map[string]string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	snapshot := make(map[string]string)

	for key, value := range m.data {
		snapshot[key] = value
	}

	return snapshot
}
func (m *MemTable) Clear() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.data = make(map[string]string)
}
