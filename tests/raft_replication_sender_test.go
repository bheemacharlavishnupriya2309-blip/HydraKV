package tests

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/api"
	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/internal/raft"
	"google.golang.org/grpc"
)

func TestReplicateToPeer(t *testing.T) {
	// Create the leader and follower.
	leader := raft.NewNode(1, []int{2, 3})
	follower := raft.NewNode(2, []int{1, 3})

	// Register the leader's state machine callback.
	var appliedCommands []string

	leader.SetApplyFunc(func(entry raft.LogEntry) error {
		appliedCommands = append(appliedCommands, entry.Command)
		return nil
	})

	// Elect node 1 as leader.
	leader.StartElection()

	elected := leader.RecordVote(1, 2, true)
	if !elected {
		t.Fatal("Node 1 should become leader")
	}

	// Start a temporary gRPC server for the follower.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	grpcServer := grpc.NewServer()

	api.RegisterRaftServiceServer(
		grpcServer,
		raft.NewGRPCService(follower),
	)

	go grpcServer.Serve(listener)
	defer grpcServer.Stop()

	// Add a log entry to the leader.
	_, err = leader.AppendLogDurable("PUT name Vishnu")
	if err != nil {
		t.Fatalf("Leader could not append log: %v", err)
	}

	// Replicate the entry to node 2.
	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	err = leader.ReplicateToPeer(
		ctx,
		2,
		listener.Addr().String(),
	)
	if err != nil {
		t.Fatalf("Replication failed: %v", err)
	}

	// Verify the follower received the entry.
	logs := follower.GetLog()

	if len(logs) != 1 {
		t.Fatalf("Expected 1 follower log entry, got %d", len(logs))
	}

	if logs[0].Command != "PUT name Vishnu" {
		t.Fatalf("Unexpected command: %s", logs[0].Command)
	}

	if logs[0].Index != 0 {
		t.Fatalf("Expected index 0, got %d", logs[0].Index)
	}

	// Verify majority-based commitment on the leader.
	commitIndex := leader.GetCommitIndex()

	if commitIndex != 0 {
		t.Fatalf("Expected leader CommitIndex 0, got %d", commitIndex)
	}

	// Verify the committed command was applied.
	if len(appliedCommands) != 1 {
		t.Fatalf(
			"Expected 1 applied command, got %d",
			len(appliedCommands),
		)
	}

	if appliedCommands[0] != "PUT name Vishnu" {
		t.Fatalf(
			"Unexpected applied command: %s",
			appliedCommands[0],
		)
	}

	t.Log("Follower successfully received the log entry")
	t.Log("Leader successfully committed the log entry with a majority")
	t.Log("Leader successfully applied the committed entry")
}
