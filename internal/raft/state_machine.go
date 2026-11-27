package raft

import "fmt"

// SetApplyFunc registers the function that applies
// a committed log entry to the storage engine.
func (n *Node) SetApplyFunc(apply func(LogEntry) error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.applyFunc = apply
}

// ApplyCommittedEntries applies all committed entries
// that have not yet been applied.
func (n *Node) ApplyCommittedEntries() error {
	n.applyMu.Lock()
	defer n.applyMu.Unlock()

	for {
		n.mu.Lock()

		// Check whether all committed entries are applied.
		if n.LastApplied >= n.CommitIndex {
			n.mu.Unlock()
			return nil
		}

		nextIndex := n.LastApplied + 1

		// Validate the next log index.
		if nextIndex < 0 || nextIndex >= len(n.Log) {
			n.mu.Unlock()
			return fmt.Errorf(
				"invalid log index %d for committed entry",
				nextIndex,
			)
		}

		entry := n.Log[nextIndex]
		apply := n.applyFunc

		n.mu.Unlock()

		// Ensure an application function is registered.
		if apply == nil {
			return fmt.Errorf("state machine apply function is not configured")
		}

		// Apply the entry to the storage engine.
		if err := apply(entry); err != nil {
			return fmt.Errorf(
				"failed to apply log entry %d: %w",
				entry.Index,
				err,
			)
		}

		// Update LastApplied after successful application.
		n.mu.Lock()

		oldLastApplied := n.LastApplied
		n.LastApplied = nextIndex

		// Persist the updated state.
		if err := n.persistLocked(); err != nil {
			n.LastApplied = oldLastApplied
			n.mu.Unlock()

			return fmt.Errorf(
				"failed to persist LastApplied: %w",
				err,
			)
		}

		n.mu.Unlock()
	}
}
