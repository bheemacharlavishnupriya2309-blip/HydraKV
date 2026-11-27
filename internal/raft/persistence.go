package raft

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// persistentState represents the Raft state stored on disk.
type persistentState struct {
	CurrentTerm int        `json:"current_term"`
	VotedFor    int        `json:"voted_for"`
	Log         []LogEntry `json:"log"`
	CommitIndex int        `json:"commit_index"`
	LastApplied int        `json:"last_applied"`
}

// writePersistentState safely writes Raft state to disk.
func writePersistentState(filename string, state persistentState) error {
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to encode Raft state: %w", err)
	}

	dir := filepath.Dir(filename)

	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("failed to create state directory: %w", err)
	}

	tempFile, err := os.CreateTemp(dir, ".raft-state-*")
	if err != nil {
		return fmt.Errorf("failed to create temporary state file: %w", err)
	}

	tempName := tempFile.Name()
	defer os.Remove(tempName)

	if err := tempFile.Chmod(0600); err != nil {
		tempFile.Close()
		return err
	}

	if _, err := tempFile.Write(data); err != nil {
		tempFile.Close()
		return fmt.Errorf("failed to write Raft state: %w", err)
	}

	if err := tempFile.Sync(); err != nil {
		tempFile.Close()
		return fmt.Errorf("failed to sync Raft state: %w", err)
	}

	if err := tempFile.Close(); err != nil {
		return fmt.Errorf("failed to close temporary state file: %w", err)
	}

	if err := os.Rename(tempName, filename); err != nil {
		return fmt.Errorf("failed to replace Raft state file: %w", err)
	}

	dirFile, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("failed to open state directory: %w", err)
	}

	defer dirFile.Close()

	if err := dirFile.Sync(); err != nil {
		return fmt.Errorf("failed to sync state directory: %w", err)
	}

	return nil
}

// SaveState saves the current Raft state to disk.
func (n *Node) SaveState(filename string) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	state := persistentState{
		CurrentTerm: n.CurrentTerm,
		VotedFor:    n.VotedFor,
		Log:         append([]LogEntry(nil), n.Log...),
		CommitIndex: n.CommitIndex,
		LastApplied: n.LastApplied,
	}

	return writePersistentState(filename, state)
}

// LoadState loads previously saved Raft state.
func (n *Node) LoadState(filename string) error {
	data, err := os.ReadFile(filename)
	if err != nil {
		return err
	}

	var state persistentState

	if err := json.Unmarshal(data, &state); err != nil {
		return fmt.Errorf("invalid Raft state file: %w", err)
	}

	if state.CurrentTerm < 0 {
		return fmt.Errorf("invalid Raft term")
	}

	if state.CommitIndex < -1 || state.LastApplied < -1 {
		return fmt.Errorf("invalid Raft commit or applied index")
	}

	if state.LastApplied > state.CommitIndex {
		return fmt.Errorf("last applied index exceeds commit index")
	}

	if state.CommitIndex >= len(state.Log) {
		return fmt.Errorf("commit index exceeds log length")
	}

	previousTerm := 0

	for i, entry := range state.Log {
		if entry.Index != i {
			return fmt.Errorf("invalid log index at position %d", i)
		}

		if entry.Term < 0 || entry.Term > state.CurrentTerm {
			return fmt.Errorf("invalid log term at position %d", i)
		}

		if entry.Term < previousTerm {
			return fmt.Errorf("log terms are not in increasing order")
		}

		previousTerm = entry.Term
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	n.CurrentTerm = state.CurrentTerm
	n.VotedFor = state.VotedFor
	n.Log = append([]LogEntry(nil), state.Log...)
	n.CommitIndex = state.CommitIndex
	n.LastApplied = state.LastApplied

	// A restarted node always begins as a follower.
	n.State = Follower
	n.LastHeartbeat = time.Now()
	n.VotesReceived = make(map[int]bool)

	return nil
}

// NewPersistentNode creates a Raft node and recovers its state.
func NewPersistentNode(id int, peers []int, stateFile string) (*Node, error) {
	node := NewNode(id, peers)
	node.StateFile = stateFile

	err := node.LoadState(stateFile)

	if err != nil {
		if os.IsNotExist(err) {
			// No previous state exists.
			// Save the initial state before starting.
			if saveErr := node.SaveState(stateFile); saveErr != nil {
				return nil, fmt.Errorf(
					"failed to initialize Raft state: %w",
					saveErr,
				)
			}

			return node, nil
		}

		return nil, fmt.Errorf(
			"failed to recover Raft state: %w",
			err,
		)
	}

	return node, nil
}

// persistLocked saves state while the Node mutex is already locked.
func (n *Node) persistLocked() error {
	if n.StateFile == "" {
		return nil
	}

	state := persistentState{
		CurrentTerm: n.CurrentTerm,
		VotedFor:    n.VotedFor,
		Log:         append([]LogEntry(nil), n.Log...),
		CommitIndex: n.CommitIndex,
		LastApplied: n.LastApplied,
	}

	return writePersistentState(n.StateFile, state)
}
