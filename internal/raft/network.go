package raft

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// StartElectionRPC starts an election and requests votes
// from all configured peer nodes.
func (n *Node) StartElectionRPC(
	ctx context.Context,
	peerAddresses map[int]string,
) error {

	args, err := n.StartElectionDurable()
	if err != nil {
		return err
	}

	var wg sync.WaitGroup

	for _, peerID := range n.Peers {
		address := peerAddresses[peerID]

		if address == "" {
			fmt.Printf("Node %d: Address missing for peer %d\n", n.ID, peerID)
			continue
		}

		wg.Add(1)

		go func(id int, addr string) {
			defer wg.Done()

			callCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()

			conn, err := grpc.DialContext(
				callCtx,
				addr,
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithBlock(),
			)

			if err != nil {
				fmt.Printf("Node %d: Cannot connect to node %d: %v\n", n.ID, id, err)
				return
			}
			defer conn.Close()

			client := api.NewRaftServiceClient(conn)

			response, err := client.RequestVote(
				callCtx,
				&api.RequestVoteRPCRequest{
					Term:         int32(args.Term),
					CandidateId:  int32(args.CandidateID),
					LastLogIndex: int32(args.LastLogIndex),
					LastLogTerm:  int32(args.LastLogTerm),
				},
			)

			if err != nil {
				fmt.Printf("Node %d: Voting request to node %d failed: %v\n", n.ID, id, err)
				return
			}

			n.RecordVote(
				int(response.Term),
				id,
				response.VoteGranted,
			)

			if response.VoteGranted {
				fmt.Printf("Node %d: Received vote from node %d\n", n.ID, id)
			}
		}(peerID, address)
	}

	wg.Wait()

	n.mu.Lock()
	state := n.State
	term := n.CurrentTerm
	n.mu.Unlock()

	if state == Leader {
		fmt.Printf("Node %d won the election in term %d\n", n.ID, term)
		return nil
	}

	return fmt.Errorf("node %d did not receive enough votes", n.ID)
}
