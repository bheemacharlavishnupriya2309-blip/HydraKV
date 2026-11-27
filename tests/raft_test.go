package tests

import (
	"testing"
	"time"

	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/internal/raft"
)

func TestNewNode(t *testing.T) {
	node := raft.NewNode(1, []int{2, 3})

	if node.ID != 1 {
		t.Errorf("Expected ID 1, got %d", node.ID)
	}

	if node.State != raft.Follower {
		t.Error("New node should be Follower")
	}

	if node.CurrentTerm != 0 {
		t.Errorf("Expected term 0, got %d", node.CurrentTerm)
	}

	if node.VotedFor != -1 {
		t.Errorf("Expected VotedFor -1, got %d", node.VotedFor)
	}

	if len(node.Peers) != 2 {
		t.Errorf("Expected 2 peers, got %d", len(node.Peers))
	}
}

func TestRequestVote(t *testing.T) {
	node := raft.NewNode(1, []int{2, 3})

	reply := node.RequestVote(raft.RequestVoteArgs{
		Term:        1,
		CandidateID: 2,
	})

	if !reply.VoteGranted {
		t.Error("Vote should be granted to candidate 2")
	}

	reply = node.RequestVote(raft.RequestVoteArgs{
		Term:        1,
		CandidateID: 3,
	})

	if reply.VoteGranted {
		t.Error("Node should not grant a second vote in the same term")
	}

	reply = node.RequestVote(raft.RequestVoteArgs{
		Term:        0,
		CandidateID: 3,
	})

	if reply.VoteGranted {
		t.Error("Old term request should be rejected")
	}
}

func TestRequestVoteNewTerm(t *testing.T) {
	node := raft.NewNode(1, []int{2, 3})

	node.RequestVote(raft.RequestVoteArgs{
		Term:        1,
		CandidateID: 2,
	})

	reply := node.RequestVote(raft.RequestVoteArgs{
		Term:        2,
		CandidateID: 3,
	})

	if !reply.VoteGranted {
		t.Error("Vote should be granted in the newer term")
	}

	if node.CurrentTerm != 2 {
		t.Errorf("Expected term 2, got %d", node.CurrentTerm)
	}
}

func TestStartElection(t *testing.T) {
	node := raft.NewNode(1, []int{2, 3})

	args := node.StartElection()

	if node.State != raft.Candidate {
		t.Error("Node should become Candidate")
	}

	if node.CurrentTerm != 1 {
		t.Errorf("Expected term 1, got %d", node.CurrentTerm)
	}

	if node.VotedFor != node.ID {
		t.Error("Candidate should vote for itself")
	}

	if args.CandidateID != 1 {
		t.Error("Incorrect candidate ID")
	}

	if args.Term != 1 {
		t.Error("Incorrect election term")
	}
}

func TestMajorityVoteElectsLeader(t *testing.T) {
	node := raft.NewNode(1, []int{2, 3})

	node.StartElection()

	elected := node.RecordVote(1, 2, true)

	if !elected {
		t.Error("Node should become Leader after receiving majority votes")
	}

	if node.State != raft.Leader {
		t.Error("Node state should be Leader")
	}
}

func TestDuplicateVoteRejected(t *testing.T) {
	node := raft.NewNode(1, []int{2, 3})

	node.StartElection()

	first := node.RecordVote(1, 2, true)

	if !first {
		t.Error("First peer vote should complete majority")
	}

	second := node.RecordVote(1, 2, true)

	if second {
		t.Error("Duplicate vote should be rejected")
	}
}

func TestHandleHeartbeat(t *testing.T) {
	node := raft.NewNode(2, []int{1, 3})

	node.StartElection()

	reply := node.HandleHeartbeat(raft.AppendEntriesArgs{
		Term:     2,
		LeaderID: 1,
	})

	if !reply.Success {
		t.Error("Heartbeat should be accepted")
	}

	if node.State != raft.Follower {
		t.Error("Node should become Follower")
	}

	if node.CurrentTerm != 2 {
		t.Errorf("Expected term 2, got %d", node.CurrentTerm)
	}
}

func TestRejectOldHeartbeat(t *testing.T) {
	node := raft.NewNode(2, []int{1, 3})

	node.StartElection()

	reply := node.HandleHeartbeat(raft.AppendEntriesArgs{
		Term:     0,
		LeaderID: 1,
	})

	if reply.Success {
		t.Error("Old heartbeat should be rejected")
	}
}

func TestStartHeartbeat(t *testing.T) {
	node := raft.NewNode(1, []int{2, 3})

	node.StartElection()
	node.RecordVote(1, 2, true)

	node.HeartbeatTimeout = 50 * time.Millisecond

	stopCh := make(chan struct{})
	heartbeatCh := make(chan raft.AppendEntriesArgs, 5)

	go node.StartHeartbeat(stopCh, heartbeatCh)

	select {
	case heartbeat := <-heartbeatCh:
		if heartbeat.LeaderID != 1 {
			t.Errorf("Expected LeaderID 1, got %d", heartbeat.LeaderID)
		}

		if heartbeat.Term != 1 {
			t.Errorf("Expected term 1, got %d", heartbeat.Term)
		}

	case <-time.After(500 * time.Millisecond):
		close(stopCh)
		t.Fatal("Heartbeat was not generated")
	}

	close(stopCh)
}

func TestHeartbeatStopsAfterLeadershipLost(t *testing.T) {
	node := raft.NewNode(1, []int{2, 3})

	node.StartElection()
	node.RecordVote(1, 2, true)

	node.HeartbeatTimeout = 30 * time.Millisecond

	stopCh := make(chan struct{})
	heartbeatCh := make(chan raft.AppendEntriesArgs, 5)

	go node.StartHeartbeat(stopCh, heartbeatCh)

	select {
	case <-heartbeatCh:
	case <-time.After(500 * time.Millisecond):
		close(stopCh)
		t.Fatal("First heartbeat was not generated")
	}

	// Change Leader into Follower.
	node.SetState(raft.Follower)

	// Wait for heartbeat generation to stop.
	time.Sleep(100 * time.Millisecond)

	close(stopCh)

	select {
	case <-heartbeatCh:
		t.Fatal("Heartbeat generated after leadership was lost")
	default:
	}
}

func TestAppendLog(t *testing.T) {
	node := raft.NewNode(1, []int{2, 3})

	node.StartElection()

	entry1 := node.AppendLog("PUT name Vishnu")
	entry2 := node.AppendLog("PUT age 21")

	if entry1.Index != 0 {
		t.Errorf("Expected index 0, got %d", entry1.Index)
	}

	if entry2.Index != 1 {
		t.Errorf("Expected index 1, got %d", entry2.Index)
	}

	if entry1.Term != 1 {
		t.Errorf("Expected term 1, got %d", entry1.Term)
	}

	if entry1.Command != "PUT name Vishnu" {
		t.Errorf("Unexpected command: %s", entry1.Command)
	}

	if entry2.Command != "PUT age 21" {
		t.Errorf("Unexpected command: %s", entry2.Command)
	}
}

func TestGetLog(t *testing.T) {
	node := raft.NewNode(1, []int{2, 3})

	node.AppendLog("PUT name Vishnu")
	node.AppendLog("PUT age 21")

	logs := node.GetLog()

	if len(logs) != 2 {
		t.Fatalf("Expected 2 log entries, got %d", len(logs))
	}

	if logs[0].Command != "PUT name Vishnu" {
		t.Error("First log entry is incorrect")
	}

	if logs[1].Command != "PUT age 21" {
		t.Error("Second log entry is incorrect")
	}

	// Verify GetLog returns a copy.
	logs[0].Command = "MODIFIED"

	originalLogs := node.GetLog()

	if originalLogs[0].Command != "PUT name Vishnu" {
		t.Error("GetLog returned a reference instead of an independent copy")
	}
}

func TestReplicateEntries(t *testing.T) {
	follower := raft.NewNode(2, []int{1, 3})

	entries := []raft.LogEntry{
		{
			Index:   0,
			Term:    1,
			Command: "PUT name Vishnu",
		},
		{
			Index:   1,
			Term:    1,
			Command: "PUT age 21",
		},
	}

	reply := follower.ReplicateEntries(raft.AppendEntriesRequest{
		Term:         1,
		LeaderID:     1,
		PrevLogIndex: -1,
		PrevLogTerm:  0,
		Entries:      entries,
		LeaderCommit: 0,
	})

	if !reply.Success {
		t.Fatal("Follower should accept valid log entries")
	}

	logs := follower.GetLog()

	if len(logs) != 2 {
		t.Fatalf("Expected 2 entries, got %d", len(logs))
	}

	if logs[0].Command != "PUT name Vishnu" {
		t.Error("First log entry is incorrect")
	}

	if logs[1].Command != "PUT age 21" {
		t.Error("Second log entry is incorrect")
	}
}

func TestRejectOldTermReplication(t *testing.T) {
	follower := raft.NewNode(2, []int{1, 3})

	follower.RequestVote(raft.RequestVoteArgs{
		Term:        2,
		CandidateID: 1,
	})

	reply := follower.ReplicateEntries(raft.AppendEntriesRequest{
		Term:         1,
		LeaderID:     1,
		PrevLogIndex: -1,
	})

	if reply.Success {
		t.Error("Follower should reject an old-term replication request")
	}
}

func TestRejectReplicationWithWrongPreviousIndex(t *testing.T) {
	follower := raft.NewNode(2, []int{1, 3})

	reply := follower.ReplicateEntries(raft.AppendEntriesRequest{
		Term:         1,
		LeaderID:     1,
		PrevLogIndex: 5,
		PrevLogTerm:  1,
	})

	if reply.Success {
		t.Error("Follower should reject an invalid previous log index")
	}
}

func TestReplicationDoesNotDuplicateEntries(t *testing.T) {
	follower := raft.NewNode(2, []int{1, 3})

	entries := []raft.LogEntry{
		{
			Index:   0,
			Term:    1,
			Command: "PUT name Vishnu",
		},
	}

	request := raft.AppendEntriesRequest{
		Term:         1,
		LeaderID:     1,
		PrevLogIndex: -1,
		PrevLogTerm:  0,
		Entries:      entries,
	}

	first := follower.ReplicateEntries(request)
	second := follower.ReplicateEntries(request)

	if !first.Success || !second.Success {
		t.Fatal("Replication should succeed both times")
	}

	logs := follower.GetLog()

	if len(logs) != 1 {
		t.Fatalf("Expected 1 entry, got %d", len(logs))
	}
}
