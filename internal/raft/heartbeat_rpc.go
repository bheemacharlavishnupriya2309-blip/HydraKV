package raft

import (
	"context"
	"fmt"
	"time"
)

func (n *Node) StartHeartbeatRPC(
	ctx context.Context,
	peerAddresses map[int]string,
) {
	interval := n.HeartbeatTimeout
	if interval <= 0 {
		interval = time.Second
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return

		case <-ticker.C:
			n.mu.Lock()

			if n.State != Leader {
				n.mu.Unlock()
				return
			}

			peers := make([]int, len(n.Peers))
			copy(peers, n.Peers)

			n.mu.Unlock()

			for _, peerID := range peers {
				address := peerAddresses[peerID]

				if address == "" {
					fmt.Printf(
						"Node %d: Address missing for peer %d\n",
						n.ID,
						peerID,
					)
					continue
				}

				go func(id int, addr string) {
					callCtx, cancel := context.WithTimeout(
						ctx,
						750*time.Millisecond,
					)
					defer cancel()

					err := n.ReplicateToPeer(callCtx, id, addr)

					if err != nil && ctx.Err() == nil {
						fmt.Printf(
							"Node %d: Heartbeat to peer %d failed: %v\n",
							n.ID,
							id,
							err,
						)
					}
				}(peerID, address)
			}
		}
	}
}
