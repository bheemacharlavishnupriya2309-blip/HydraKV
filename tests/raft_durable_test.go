package tests

import (
	"path/filepath"
	"testing"

	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/internal/raft"
)

func TestRaftDurableLogRestart(t *testing.T) {
	stateFile := filepath.Join(t.TempDir(), "node1", "raft-state.json")

	// Create a persistent Raft node.
	node, err := raft.NewPersistentNode(1, []int{2, 3}, stateFile)
	if err != nil {
		t.Fatal(err)
	}

	// Start an election and persist the self-vote.
	_, err = node.StartElectionDurable()
	if err != nil {
		t.Fatal(err)
	}

	// Simulate becoming the leader for this test.
	node.SetState(raft.Leader)

	// Append a durable log entry.
	entry, err := node.AppendLogDurable("PUT name Vishnu")
	if err != nil {
		t.Fatal(err)
	}

	if entry.Index != 0 {
		t.Fatalf("Expected index 0, got %d", entry.Index)
	}

	// Simulate a restart by creating another node.
	restartedNode, err := raft.NewPersistentNode(1, []int{2, 3}, stateFile)
	if err != nil {
		t.Fatal(err)
	}

	// Verify recovered state.
	logEntries := restartedNode.GetLog()

	if len(logEntries) != 1 {
		t.Fatalf("Expected 1 log entry, got %d", len(logEntries))
	}

	if logEntries[0].Command != "PUT name Vishnu" {
		t.Fatalf("Unexpected recovered command: %s", logEntries[0].Command)
	}

	if restartedNode.CurrentTerm != 1 {
		t.Fatalf("Expected term 1, got %d", restartedNode.CurrentTerm)
	}

	if restartedNode.VotedFor != 1 {
		t.Fatalf("Expected vote for node 1, got %d", restartedNode.VotedFor)
	}

	if restartedNode.State != raft.Follower {
		t.Fatal("Restarted node should be a follower")
	}

	t.Log("Raft durable log restart test passed")
}
