package raft

import "fmt"

// advanceCommitIndexLocked advances CommitIndex when a majority
// of the cluster has replicated an entry.
//
// The caller must hold n.mu.
func (n *Node) advanceCommitIndexLocked() (bool, error) {
	if n.State != Leader {
		return false, fmt.Errorf("only the leader can advance CommitIndex")
	}

	clusterSize := len(n.Peers) + 1
	majority := clusterSize/2 + 1

	// Check entries from newest to oldest.
	for index := len(n.Log) - 1; index > n.CommitIndex; index-- {

		// Raft only allows a leader to advance CommitIndex
		// directly for entries from its current term.
		if n.Log[index].Term != n.CurrentTerm {
			continue
		}

		// The leader itself has this entry.
		replicatedCount := 1

		// Count followers that have replicated this entry.
		for _, peerID := range n.Peers {
			if n.matchIndex[peerID] >= index {
				replicatedCount++
			}
		}

		if replicatedCount >= majority {
			oldCommitIndex := n.CommitIndex
			n.CommitIndex = index

			// Persist the new commit index.
			if err := n.persistLocked(); err != nil {
				n.CommitIndex = oldCommitIndex
				return false, fmt.Errorf("failed to persist CommitIndex: %w", err)
			}

			return true, nil
		}
	}

	return false, nil
}
