package storage

import (
	"bufio"
	"encoding/json"
	"os"
)

type LogEntry struct {
	Operation string `json:"operation"`
	Key       string `json:"key"`
	Value     string `json:"value"`
}

type WAL struct {
	file *os.File
}

func NewWAL(filename string) (*WAL, error) {
	file, err := os.OpenFile(
		filename,
		os.O_CREATE|os.O_RDWR|os.O_APPEND,
		0644,
	)

	if err != nil {
		return nil, err
	}

	return &WAL{file: file}, nil
}

func (w *WAL) Write(entry LogEntry) error {
	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}

	_, err = w.file.Write(append(data, '\n'))
	if err != nil {
		return err
	}

	return w.file.Sync()
}

func (w *WAL) Recover() ([]LogEntry, error) {
	_, err := w.file.Seek(0, 0)
	if err != nil {
		return nil, err
	}

	var entries []LogEntry

	scanner := bufio.NewScanner(w.file)

	for scanner.Scan() {
		var entry LogEntry

		err := json.Unmarshal(scanner.Bytes(), &entry)
		if err != nil {
			return nil, err
		}

		entries = append(entries, entry)
	}

	if err := scanner.Err(); err != nil {
		return nil, err
	}

	return entries, nil
}

func (w *WAL) Close() error {
	return w.file.Close()
}
func (w *WAL) Reset() error {
	if err := w.file.Truncate(0); err != nil {
		return err
	}

	if _, err := w.file.Seek(0, 0); err != nil {
		return err
	}

	return w.file.Sync()
}
