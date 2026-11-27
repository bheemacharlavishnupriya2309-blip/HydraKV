package raft

import (
	"context"
	"fmt"
	"math/rand"
	"time"
)

// randomizedElectionTimeout returns a timeout between
// ElectionTimeout and twice ElectionTimeout.
func (n *Node) randomizedElectionTimeout() time.Duration {
	n.mu.Lock()
	base := n.ElectionTimeout
	n.mu.Unlock()

	if base <= 0 {
		base = 3 * time.Second
	}

	jitter := time.Duration(rand.Int63n(int64(base)))
	return base + jitter
}

// RunElectionLoop continuously checks whether an election
// should start because no heartbeat has arrived.
func (n *Node) RunElectionLoop(
	ctx context.Context,
	peerAddresses map[int]string,
) {
	for {
		timeout := n.randomizedElectionTimeout()
		timer := time.NewTimer(timeout)

		select {
		case <-ctx.Done():
			timer.Stop()
			return

		case <-timer.C:
		}

		n.mu.Lock()

		elapsed := time.Since(n.LastHeartbeat)
		shouldStart := n.State != Leader && elapsed >= timeout

		n.mu.Unlock()

		if !shouldStart {
			continue
		}

		fmt.Printf(
			"Node %d: Election timeout reached. Starting election...\n",
			n.ID,
		)

		err := n.StartElectionRPC(ctx, peerAddresses)

		if err != nil {
			fmt.Printf(
				"Node %d: Election RPC error: %v\n",
				n.ID,
				err,
			)
		}

		n.mu.Lock()
		state := n.State
		term := n.CurrentTerm
		n.mu.Unlock()
		if state == Leader {
			fmt.Printf("Node %d: Became LEADER in term %d\n", n.ID, term)
			go n.StartHeartbeatRPC(ctx, peerAddresses)
		}

		fmt.Printf(
			"Node %d: Election result - State: %v, Term: %d\n",
			n.ID,
			state,
			term,
		)
	}
}
