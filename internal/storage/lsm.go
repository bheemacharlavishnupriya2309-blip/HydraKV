package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

type LSMStore struct {
	memtable        *MemTable
	wal             *WAL
	sstables        []*SSTable
	mu              sync.Mutex
	maxMemTableSize int
	dataDir         string
	nextSSTableID   int
}

// Extract the numeric ID from an SSTable filename.
func getSSTableID(filename string) (int, error) {
	name := filepath.Base(filename)
	id := strings.TrimSuffix(
		strings.TrimPrefix(name, "sstable_"),
		".db",
	)

	return strconv.Atoi(id)
}

// Load existing SSTable files from the data directory.
func loadSSTables(dataDir string) ([]*SSTable, error) {
	entries, err := os.ReadDir(dataDir)
	if err != nil {
		return nil, err
	}

	var filenames []string

	for _, entry := range entries {
		name := entry.Name()

		if entry.IsDir() {
			continue
		}

		if strings.HasPrefix(name, "sstable_") &&
			strings.HasSuffix(name, ".db") {

			if _, err := getSSTableID(name); err == nil {
				filenames = append(filenames, name)
			}
		}
	}

	sort.Slice(filenames, func(i, j int) bool {
		id1, _ := getSSTableID(filenames[i])
		id2, _ := getSSTableID(filenames[j])
		return id1 < id2
	})

	var sstables []*SSTable

	for _, filename := range filenames {
		path := filepath.Join(dataDir, filename)
		sstable := NewSSTable(path)

		if _, err := sstable.Read(); err != nil {
			return nil, fmt.Errorf(
				"failed to load %s: %w",
				filename,
				err,
			)
		}

		sstables = append(sstables, sstable)
	}

	return sstables, nil
}

// Create a new LSM store using the default data directory.
func NewLSMStore() (*LSMStore, error) {
	return NewLSMStoreWithDir("data")
}

// Create a new LSM store using a specified directory.
func NewLSMStoreWithDir(dataDir string) (*LSMStore, error) {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, err
	}

	wal, err := NewWAL(filepath.Join(dataDir, "wal.log"))
	if err != nil {
		return nil, err
	}

	store := &LSMStore{
		memtable:        NewMemTable(),
		wal:             wal,
		sstables:        make([]*SSTable, 0),
		maxMemTableSize: 3,
		dataDir:         dataDir,
		nextSSTableID:   1,
	}

	store.sstables, err = loadSSTables(dataDir)
	if err != nil {
		wal.Close()
		return nil, err
	}

	// Find the next unused SSTable ID.
	for _, sstable := range store.sstables {
		id, err := getSSTableID(sstable.filename)
		if err != nil {
			wal.Close()
			return nil, err
		}

		if id >= store.nextSSTableID {
			store.nextSSTableID = id + 1
		}
	}

	// Recover remaining WAL records.
	entries, err := wal.Recover()
	if err != nil {
		wal.Close()
		return nil, err
	}

	for _, entry := range entries {
		store.memtable.apply(entry)
	}

	return store, nil
}

// Insert or update a key-value pair.
func (s *LSMStore) Put(key, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry := LogEntry{
		Operation: "PUT",
		Key:       key,
		Value:     value,
	}

	// Write to WAL first.
	if err := s.wal.Write(entry); err != nil {
		return err
	}

	s.memtable.Put(key, value)

	if s.memtable.Size() >= s.maxMemTableSize {
		return s.flushLocked()
	}

	return nil
}

// Retrieve a value from MemTable or SSTables.
func (s *LSMStore) Get(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	value, ok := s.memtable.Get(key)

	if ok {
		if value == TombstoneValue {
			return "", false
		}
		return value, true
	}

	// Search newest SSTable first.
	for i := len(s.sstables) - 1; i >= 0; i-- {
		data, err := s.sstables[i].Read()
		if err != nil {
			continue
		}

		value, ok := data[key]

		if ok {
			if value == TombstoneValue {
				return "", false
			}
			return value, true
		}
	}

	return "", false
}

// Write MemTable data to an SSTable.
// The caller must already hold s.mu.
func (s *LSMStore) flushLocked() error {
	data := s.memtable.Snapshot()

	if len(data) == 0 {
		return nil
	}

	filename := filepath.Join(
		s.dataDir,
		fmt.Sprintf("sstable_%d.db", s.nextSSTableID),
	)

	sstable := NewSSTable(filename)

	if err := sstable.Write(data); err != nil {
		return err
	}

	// Reserve this ID once the file has been written.
	s.nextSSTableID++

	// Reset WAL only after SSTable write succeeds.
	if err := s.wal.Reset(); err != nil {
		return err
	}

	s.sstables = append(s.sstables, sstable)
	s.memtable.Clear()

	return nil
}

// Manually flush MemTable.
func (s *LSMStore) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.flushLocked()
}

// Compact all SSTables into one SSTable.
func (s *LSMStore) Compact() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// No need to compact zero or one SSTable.
	if len(s.sstables) < 2 {
		return nil
	}

	mergedData := make(map[string]string)

	// Read from oldest to newest.
	// Newer values overwrite older values.
	for _, sstable := range s.sstables {
		data, err := sstable.Read()
		if err != nil {
			return err
		}

		for key, value := range data {
			mergedData[key] = value
		}
	}

	// Create a new SSTable using a unique ID.
	filename := filepath.Join(
		s.dataDir,
		fmt.Sprintf("sstable_%d.db", s.nextSSTableID),
	)

	newSSTable := NewSSTable(filename)

	// Write the merged data before deleting old files.
	if err := newSSTable.Write(mergedData); err != nil {
		return err
	}

	s.nextSSTableID++

	// Keep the new SSTable registered as the newest table.
	oldSSTables := s.sstables
	s.sstables = append(s.sstables, newSSTable)

	// Delete old SSTable files only after the new file is durable.
	for _, old := range oldSSTables {
		if err := os.Remove(old.filename); err != nil &&
			!os.IsNotExist(err) {

			// Refresh the in-memory list if deletion fails.
			loaded, loadErr := loadSSTables(s.dataDir)
			if loadErr == nil {
				s.sstables = loaded
			}

			return fmt.Errorf("failed to remove old SSTable: %w", err)
		}
	}

	// Persist directory changes.
	if err := syncDirectory(s.dataDir); err != nil {
		loaded, loadErr := loadSSTables(s.dataDir)
		if loadErr == nil {
			s.sstables = loaded
		}
		return err
	}

	// Only the compacted SSTable remains.
	s.sstables = []*SSTable{newSSTable}

	return nil
}

// Delete a key using a tombstone.
func (s *LSMStore) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	value, ok := s.memtable.Get(key)

	if ok && value == TombstoneValue {
		return fmt.Errorf("key not found")
	}

	if !ok {
		for i := len(s.sstables) - 1; i >= 0; i-- {
			data, err := s.sstables[i].Read()
			if err != nil {
				return err
			}

			value, found := data[key]

			if found {
				if value == TombstoneValue {
					return fmt.Errorf("key not found")
				}

				ok = true
				break
			}
		}
	}

	if !ok {
		return fmt.Errorf("key not found")
	}

	entry := LogEntry{
		Operation: "DELETE",
		Key:       key,
	}

	if err := s.wal.Write(entry); err != nil {
		return err
	}

	s.memtable.Put(key, TombstoneValue)

	return nil
}

// ApplyDelete writes a tombstone without checking whether
// the key exists. This makes Raft DELETE replay safe.
func (s *LSMStore) ApplyDelete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry := LogEntry{
		Operation: "DELETE",
		Key:       key,
	}

	// Write the DELETE operation to the WAL first.
	if err := s.wal.Write(entry); err != nil {
		return err
	}

	// Apply the tombstone to the MemTable.
	s.memtable.Put(key, TombstoneValue)

	// Flush if the MemTable reaches its size limit.
	if s.memtable.Size() >= s.maxMemTableSize {
		return s.flushLocked()
	}

	return nil
}

// Close the WAL.
func (s *LSMStore) Close() error {
	return s.wal.Close()
}

// Return current MemTable size.
func (s *LSMStore) MemTableSize() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.memtable.Size()
}
