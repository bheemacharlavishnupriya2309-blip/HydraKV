package raft

import (
	"time"
)

// StartHeartbeat periodically generates heartbeat messages.
// It stops when the node is no longer Leader.
func (n *Node) StartHeartbeat(stopCh <-chan struct{}, heartbeatCh chan<- AppendEntriesArgs) {
	ticker := time.NewTicker(n.HeartbeatTimeout)
	defer ticker.Stop()

	for {
		select {
		case <-stopCh:
			return

		case <-ticker.C:
			n.mu.Lock()

			if n.State != Leader {
				n.mu.Unlock()
				return
			}

			args := AppendEntriesArgs{
				Term:     n.CurrentTerm,
				LeaderID: n.ID,
			}

			n.mu.Unlock()

			select {
			case heartbeatCh <- args:
			case <-stopCh:
				return
			}
		}
	}
}
