package storage

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

type SSTable struct {
	filename string
}

func NewSSTable(filename string) *SSTable {
	return &SSTable{
		filename: filename,
	}
}

func (s *SSTable) Write(data map[string]string) error {
	dir := filepath.Dir(s.filename)

	file, err := os.CreateTemp(dir, ".sstable-*.tmp")
	if err != nil {
		return err
	}

	tempName := file.Name()
	defer os.Remove(tempName)

	writer := bufio.NewWriter(file)

	keys := make([]string, 0, len(data))

	for key := range data {
		keys = append(keys, key)
	}

	sort.Strings(keys)

	for _, key := range keys {
		line := fmt.Sprintf("%s=%s\n", key, data[key])

		if _, err := writer.WriteString(line); err != nil {
			file.Close()
			return err
		}
	}

	if err := writer.Flush(); err != nil {
		file.Close()
		return err
	}

	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}

	if err := file.Close(); err != nil {
		return err
	}

	if err := os.Rename(tempName, s.filename); err != nil {
		return err
	}

	return syncDirectory(dir)
}

func syncDirectory(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()

	return d.Sync()
}

func (s *SSTable) Read() (map[string]string, error) {
	file, err := os.Open(s.filename)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	data := make(map[string]string)

	scanner := bufio.NewScanner(file)

	for scanner.Scan() {
		parts := strings.SplitN(scanner.Text(), "=", 2)

		if len(parts) != 2 {
			return nil, fmt.Errorf("invalid SSTable record")
		}

		data[parts[0]] = parts[1]
	}

	if err := scanner.Err(); err != nil {
		return nil, err
	}

	return data, nil
}
