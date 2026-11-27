package tests

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/api"
	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/internal/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// TestRaftRequestVoteGRPC tests Raft voting through gRPC.
func TestRaftRequestVoteGRPC(t *testing.T) {
	node := raft.NewNode(1, []int{2, 3})

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	grpcServer := grpc.NewServer()

	api.RegisterRaftServiceServer(
		grpcServer,
		raft.NewGRPCService(node),
	)

	go grpcServer.Serve(listener)
	defer grpcServer.Stop()

	conn, err := grpc.NewClient(
		listener.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	client := api.NewRaftServiceClient(conn)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	response, err := client.RequestVote(
		ctx,
		&api.RequestVoteRPCRequest{
			Term:        1,
			CandidateId: 2,
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	if !response.VoteGranted {
		t.Fatal("Expected vote to be granted")
	}

	if response.Term != 1 {
		t.Fatalf("Expected term 1, got %d", response.Term)
	}

	t.Log("Raft RequestVote gRPC test passed successfully")
}

// TestRaftAppendEntriesGRPC tests log replication through gRPC.
func TestRaftAppendEntriesGRPC(t *testing.T) {
	node := raft.NewNode(2, []int{1, 3})

	// Register the follower's state machine callback.
	var appliedCommands []string

	node.SetApplyFunc(func(entry raft.LogEntry) error {
		appliedCommands = append(appliedCommands, entry.Command)
		return nil
	})

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	grpcServer := grpc.NewServer()

	api.RegisterRaftServiceServer(
		grpcServer,
		raft.NewGRPCService(node),
	)

	go grpcServer.Serve(listener)
	defer grpcServer.Stop()

	conn, err := grpc.NewClient(
		listener.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	client := api.NewRaftServiceClient(conn)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	response, err := client.AppendEntries(
		ctx,
		&api.AppendEntriesRPCRequest{
			Term:         1,
			LeaderId:     1,
			PrevLogIndex: -1,
			PrevLogTerm:  0,
			Entries: []*api.RaftLogEntry{
				{
					Index:   0,
					Term:    1,
					Command: "PUT name Vishnu",
				},
			},
			LeaderCommit: 0,
		},
	)

	if err != nil {
		t.Fatal(err)
	}

	if !response.Success {
		t.Fatal("Expected AppendEntries to succeed")
	}

	// Verify the follower's log.
	logEntries := node.GetLog()

	if len(logEntries) != 1 {
		t.Fatalf("Expected 1 log entry, got %d", len(logEntries))
	}

	if logEntries[0].Command != "PUT name Vishnu" {
		t.Fatalf(
			"Unexpected log command: %s",
			logEntries[0].Command,
		)
	}

	// Verify the follower applied the committed command.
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
	t.Log("Follower successfully applied the committed entry")
}
