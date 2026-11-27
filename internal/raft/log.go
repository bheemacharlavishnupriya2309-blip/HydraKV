package raft

import "fmt"

// LogEntry represents one command in the Raft log.
type LogEntry struct {
	Index   int
	Term    int
	Command string
}

// AppendLog adds an entry to the in-memory log.
// Retained for compatibility with existing tests.
func (n *Node) AppendLog(command string) LogEntry {
	n.mu.Lock()
	defer n.mu.Unlock()

	entry := LogEntry{
		Index:   len(n.Log),
		Term:    n.CurrentTerm,
		Command: command,
	}

	n.Log = append(n.Log, entry)

	return entry
}

// AppendLogDurable adds an entry and persists it to disk.
// Only a leader is allowed to append durable entries.
func (n *Node) AppendLogDurable(command string) (LogEntry, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.State != Leader {
		return LogEntry{}, fmt.Errorf("only the leader can append log entries")
	}

	entry := LogEntry{
		Index:   len(n.Log),
		Term:    n.CurrentTerm,
		Command: command,
	}

	n.Log = append(n.Log, entry)

	if err := n.persistLocked(); err != nil {
		n.Log = n.Log[:len(n.Log)-1]

		return LogEntry{}, fmt.Errorf(
			"failed to persist Raft log entry: %w",
			err,
		)
	}

	return entry, nil
}

// GetLog returns a copy of the Raft log.
func (n *Node) GetLog() []LogEntry {
	n.mu.Lock()
	defer n.mu.Unlock()

	result := make([]LogEntry, len(n.Log))
	copy(result, n.Log)

	return result
}
