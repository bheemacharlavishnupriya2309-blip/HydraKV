package server

import (
	"context"
	"encoding/json"
	"sync"

	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/api"
	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/internal/raft"
	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type GRPCServer struct {
	api.UnimplementedHydraKVServer

	store         *storage.LSMStore
	raftNode      *raft.Node
	peerAddresses map[int]string

	writeMu sync.Mutex
}

type clientCommand struct {
	Operation string `json:"operation"`
	Key       string `json:"key"`
	Value     string `json:"value,omitempty"`
}

// NewGRPCServer creates a standalone storage server.
// This preserves compatibility with existing tests.
func NewGRPCServer(store *storage.LSMStore) *GRPCServer {
	return &GRPCServer{
		store: store,
	}
}

// NewRaftGRPCServer creates a server whose writes use Raft.
func NewRaftGRPCServer(
	store *storage.LSMStore,
	node *raft.Node,
	peerAddresses map[int]string,
) *GRPCServer {
	return &GRPCServer{
		store:         store,
		raftNode:      node,
		peerAddresses: peerAddresses,
	}
}

// applyWrite appends a command to the Raft log,
// replicates it, and waits for commitment and application.
func (s *GRPCServer) applyWrite(
	ctx context.Context,
	command clientCommand,
) error {

	if s.raftNode == nil {
		return status.Error(
			codes.FailedPrecondition,
			"Raft is not configured",
		)
	}

	// Serialize client writes to simplify replication coordination.
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if !s.raftNode.IsLeader() {
		return status.Error(
			codes.FailedPrecondition,
			"this node is not the Raft leader",
		)
	}

	commandBytes, err := json.Marshal(command)
	if err != nil {
		return status.Error(codes.Internal, err.Error())
	}

	entry, err := s.raftNode.AppendLogDurable(string(commandBytes))
	if err != nil {
		return status.Error(codes.Internal, err.Error())
	}

	// Try each follower until the entry is committed and applied.
	for peerID, address := range s.peerAddresses {
		if err := ctx.Err(); err != nil {
			return status.Error(codes.DeadlineExceeded, err.Error())
		}

		if !s.raftNode.IsLeader() {
			return status.Error(
				codes.FailedPrecondition,
				"leadership changed during the write",
			)
		}

		err := s.raftNode.ReplicateToPeer(ctx, peerID, address)

		if s.raftNode.IsCommittedAndApplied(entry.Index) {
			return nil
		}

		if s.raftNode.GetCommitIndex() >= entry.Index {
			return status.Error(
				codes.Internal,
				"entry committed but could not be applied",
			)
		}

		if err != nil {
			continue
		}
	}

	if s.raftNode.IsCommittedAndApplied(entry.Index) {
		return nil
	}

	if !s.raftNode.IsLeader() {
		return status.Error(
			codes.FailedPrecondition,
			"leadership changed before the write was committed",
		)
	}

	return status.Error(
		codes.Unavailable,
		"could not commit the write with a majority of nodes",
	)
}

func (s *GRPCServer) Put(
	ctx context.Context,
	req *api.PutRequest,
) (*api.PutResponse, error) {

	if req.GetKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "key cannot be empty")
	}

	if s.raftNode == nil {
		err := s.store.Put(req.GetKey(), req.GetValue())
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
	} else {
		err := s.applyWrite(ctx, clientCommand{
			Operation: "PUT",
			Key:       req.GetKey(),
			Value:     req.GetValue(),
		})
		if err != nil {
			return nil, err
		}
	}

	return &api.PutResponse{
		Message: "Key inserted successfully",
	}, nil
}

func (s *GRPCServer) Get(
	ctx context.Context,
	req *api.GetRequest,
) (*api.GetResponse, error) {

	if req.GetKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "key cannot be empty")
	}

	value, found := s.store.Get(req.GetKey())

	if !found {
		return nil, status.Error(codes.NotFound, "key not found")
	}

	return &api.GetResponse{
		Value: value,
		Found: true,
	}, nil
}

func (s *GRPCServer) Delete(
	ctx context.Context,
	req *api.DeleteRequest,
) (*api.DeleteResponse, error) {

	if req.GetKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "key cannot be empty")
	}

	if s.raftNode == nil {
		err := s.store.Delete(req.GetKey())
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
	} else {
		err := s.applyWrite(ctx, clientCommand{
			Operation: "DELETE",
			Key:       req.GetKey(),
		})
		if err != nil {
			return nil, err
		}
	}

	return &api.DeleteResponse{
		Message: "Key deleted successfully",
	}, nil
}
