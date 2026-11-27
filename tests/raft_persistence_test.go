package tests

import (
	"path/filepath"
	"testing"

	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/internal/raft"
)

func TestRaftStatePersistence(t *testing.T) {
	// Create the original Raft node.
	node := raft.NewNode(1, []int{2, 3})

	// Start an election to update the term and vote.
	node.StartElection()

	// Add an entry to the Raft log.
	node.AppendLog("PUT name Vishnu")

	// Save the node's state to a file.
	stateFile := filepath.Join(t.TempDir(), "node1", "raft-state.json")

	err := node.SaveState(stateFile)
	if err != nil {
		t.Fatalf("Failed to save Raft state: %v", err)
	}

	// Simulate a restart by creating a new node.
	restartedNode := raft.NewNode(1, []int{2, 3})

	// Recover the saved state.
	err = restartedNode.LoadState(stateFile)
	if err != nil {
		t.Fatalf("Failed to load Raft state: %v", err)
	}

	// Verify the recovered term.
	if restartedNode.CurrentTerm != 1 {
		t.Errorf("Expected term 1, got %d", restartedNode.CurrentTerm)
	}

	// Verify the recovered vote.
	if restartedNode.VotedFor != 1 {
		t.Errorf("Expected vote for node 1, got %d", restartedNode.VotedFor)
	}

	// Verify the recovered log.
	log := restartedNode.GetLog()

	if len(log) != 1 {
		t.Fatalf("Expected 1 log entry, got %d", len(log))
	}

	if log[0].Command != "PUT name Vishnu" {
		t.Errorf("Unexpected log command: %s", log[0].Command)
	}

	// A restarted node must begin as a follower.
	if restartedNode.State != raft.Follower {
		t.Errorf("Expected Follower state after restart")
	}

	t.Log("Raft state persistence and recovery test passed")
}
