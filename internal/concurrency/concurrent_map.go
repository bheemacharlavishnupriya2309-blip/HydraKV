package concurrency

import "sync"

type ConcurrentMap struct {
	data map[string]string
	mu   sync.RWMutex
}

// Create a new Concurrent Map.
func NewConcurrentMap() *ConcurrentMap {
	return &ConcurrentMap{
		data: make(map[string]string),
	}
}

// Insert or update a key-value pair.
func (m *ConcurrentMap) Put(key, value string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.data[key] = value
}

// Retrieve a value.
func (m *ConcurrentMap) Get(key string) (string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	value, ok := m.data[key]
	return value, ok
}

// Delete a key.
func (m *ConcurrentMap) Delete(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.data, key)
}

// Return the number of elements.
func (m *ConcurrentMap) Size() int {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return len(m.data)
}
