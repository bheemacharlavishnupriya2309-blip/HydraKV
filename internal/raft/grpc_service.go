package raft

import (
	"context"

	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/api"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type GRPCService struct {
	api.UnimplementedRaftServiceServer
	Node *Node
}

func NewGRPCService(node *Node) *GRPCService {
	return &GRPCService{
		Node: node,
	}
}

// RequestVote handles incoming Raft voting requests.
func (s *GRPCService) RequestVote(
	ctx context.Context,
	req *api.RequestVoteRPCRequest,
) (*api.RequestVoteRPCResponse, error) {

	if req == nil {
		return nil, status.Error(
			codes.InvalidArgument,
			"request cannot be empty",
		)
	}

	reply, err := s.Node.RequestVoteDurable(RequestVoteArgs{
		Term:         int(req.Term),
		CandidateID:  int(req.CandidateId),
		LastLogIndex: int(req.LastLogIndex),
		LastLogTerm:  int(req.LastLogTerm),
	})

	if err != nil {
		return nil, status.Errorf(
			codes.Internal,
			"failed to persist Raft vote: %v",
			err,
		)
	}

	return &api.RequestVoteRPCResponse{
		Term:        int32(reply.Term),
		VoteGranted: reply.VoteGranted,
	}, nil
}

// AppendEntries handles incoming Raft log replication requests.
func (s *GRPCService) AppendEntries(
	ctx context.Context,
	req *api.AppendEntriesRPCRequest,
) (*api.AppendEntriesRPCResponse, error) {

	if req == nil {
		return nil, status.Error(
			codes.InvalidArgument,
			"request cannot be empty",
		)
	}

	entries := make([]LogEntry, 0, len(req.Entries))

	for _, entry := range req.Entries {
		if entry == nil {
			return nil, status.Error(
				codes.InvalidArgument,
				"log entry cannot be empty",
			)
		}

		entries = append(entries, LogEntry{
			Index:   int(entry.Index),
			Term:    int(entry.Term),
			Command: entry.Command,
		})
	}

	reply := s.Node.ReplicateEntries(AppendEntriesRequest{
		Term:         int(req.Term),
		LeaderID:     int(req.LeaderId),
		PrevLogIndex: int(req.PrevLogIndex),
		PrevLogTerm:  int(req.PrevLogTerm),
		Entries:      entries,
		LeaderCommit: int(req.LeaderCommit),
	})

	// Do not apply entries if replication was rejected.
	if !reply.Success {
		return &api.AppendEntriesRPCResponse{
			Term:    int32(reply.Term),
			Success: false,
		}, nil
	}

	// Apply committed entries to the follower's state machine.
	// ReplicateEntries has returned, so the Raft mutex is released.
	if err := s.Node.ApplyCommittedEntries(); err != nil {
		return nil, status.Errorf(
			codes.Internal,
			"follower failed to apply committed entries: %v",
			err,
		)
	}

	return &api.AppendEntriesRPCResponse{
		Term:    int32(reply.Term),
		Success: true,
	}, nil
}
