package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/api"
	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/internal/raft"
	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/internal/server"
	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/internal/storage"
	"google.golang.org/grpc"
)

func main() {
	nodeID := flag.Int("id", 1, "Raft node ID")
	port := flag.String("port", "50051", "gRPC server port")
	flag.Parse()

	if *nodeID < 1 || *nodeID > 3 {
		fmt.Println("Node ID must be 1, 2, or 3")
		return
	}

	peerIDs := make([]int, 0, 2)

	for id := 1; id <= 3; id++ {
		if id != *nodeID {
			peerIDs = append(peerIDs, id)
		}
	}

	dataDir := filepath.Join(
		"data",
		fmt.Sprintf("node%d", *nodeID),
	)

	stateFile := filepath.Join(
		"data",
		"raft",
		fmt.Sprintf("node%d-state.json", *nodeID),
	)

	// Initialize LSM storage.
	store, err := storage.NewLSMStoreWithDir(dataDir)
	if err != nil {
		fmt.Println("Storage error:", err)
		return
	}
	defer store.Close()

	// Initialize persistent Raft node.
	raftNode, err := raft.NewPersistentNode(
		*nodeID,
		peerIDs,
		stateFile,
	)
	if err != nil {
		fmt.Println("Raft initialization error:", err)
		return
	}

	// Connect the Raft state machine to LSM storage.
	raftNode.SetApplyFunc(func(entry raft.LogEntry) error {
		return server.ApplyRaftEntry(store, entry)
	})

	// Recover committed entries not yet applied.
	if err := raftNode.ApplyCommittedEntries(); err != nil {
		fmt.Println("State machine recovery error:", err)
		return
	}

	fmt.Println("Raft state machine: initialized")

	// Configure addresses of all three nodes.
	allAddresses := map[int]string{
		1: "localhost:50051",
		2: "localhost:50052",
		3: "localhost:50053",
	}

	// Keep only the other two nodes as peers.
	peerAddresses := make(map[int]string)

	for id, address := range allAddresses {
		if id != *nodeID {
			peerAddresses[id] = address
		}
	}

	// Start network listener.
	listener, err := net.Listen("tcp", ":"+*port)
	if err != nil {
		fmt.Println("Listener error:", err)
		return
	}
	defer listener.Close()

	grpcServer := grpc.NewServer()

	// Register Raft-aware HydraKV storage service.
	api.RegisterHydraKVServer(
		grpcServer,
		server.NewRaftGRPCServer(
			store,
			raftNode,
			peerAddresses,
		),
	)

	// Register Raft consensus service.
	api.RegisterRaftServiceServer(
		grpcServer,
		raft.NewGRPCService(raftNode),
	)

	// Handle graceful shutdown.
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	// Start automatic Raft elections.
	go raftNode.RunElectionLoop(ctx, peerAddresses)

	fmt.Println("================================")
	fmt.Println("       HydraKV Raft Node")
	fmt.Println("================================")
	fmt.Println("Node ID:", *nodeID)
	fmt.Println("Port:", *port)
	fmt.Println("Peer IDs:", peerIDs)
	fmt.Println("Storage directory:", dataDir)
	fmt.Println("Raft state file:", stateFile)
	fmt.Println("Current term:", raftNode.CurrentTerm)
	fmt.Println("Automatic elections: enabled")
	fmt.Println("State machine recovery: enabled")
	fmt.Println("Raft-aware client writes: enabled")
	fmt.Println("Server is running...")

	go func() {
		<-ctx.Done()
		fmt.Printf(
			"\nShutting down HydraKV Node %d...\n",
			*nodeID,
		)
		grpcServer.GracefulStop()
	}()

	err = grpcServer.Serve(listener)

	if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		fmt.Println("Server error:", err)
	}
}
