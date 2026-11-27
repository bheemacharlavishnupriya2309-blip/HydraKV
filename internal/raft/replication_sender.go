package raft

import (
	"context"
	"fmt"
	"time"

	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// ReplicateToPeer sends missing log entries to one follower.
// It retries with an earlier log index if the follower rejects the request.
func (n *Node) ReplicateToPeer(
	ctx context.Context,
	peerID int,
	address string,
) error {
	if address == "" {
		return fmt.Errorf("address missing for peer %d", peerID)
	}

	for attempt := 0; attempt < 100; attempt++ {
		n.mu.Lock()

		if n.State != Leader {
			n.mu.Unlock()
			return fmt.Errorf("node %d is no longer leader", n.ID)
		}

		term := n.CurrentTerm

		if n.nextIndex == nil {
			n.nextIndex = make(map[int]int)
		}

		if n.matchIndex == nil {
			n.matchIndex = make(map[int]int)
		}

		next, exists := n.nextIndex[peerID]
		if !exists {
			next = len(n.Log)
		}

		if next < 0 {
			next = 0
		}

		if next > len(n.Log) {
			next = len(n.Log)
		}

		prevLogIndex := next - 1
		prevLogTerm := 0

		if prevLogIndex >= 0 {
			prevLogTerm = n.Log[prevLogIndex].Term
		}

		entries := make([]LogEntry, len(n.Log)-next)
		copy(entries, n.Log[next:])

		leaderCommit := n.CommitIndex
		leaderID := n.ID

		n.mu.Unlock()

		callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)

		conn, err := grpc.DialContext(
			callCtx,
			address,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithBlock(),
		)

		if err != nil {
			cancel()
			return fmt.Errorf(
				"cannot connect to peer %d: %w",
				peerID,
				err,
			)
		}

		client := api.NewRaftServiceClient(conn)

		rpcEntries := make([]*api.RaftLogEntry, 0, len(entries))

		for _, entry := range entries {
			rpcEntries = append(rpcEntries, &api.RaftLogEntry{
				Index:   int32(entry.Index),
				Term:    int32(entry.Term),
				Command: entry.Command,
			})
		}

		response, err := client.AppendEntries(
			callCtx,
			&api.AppendEntriesRPCRequest{
				Term:         int32(term),
				LeaderId:     int32(leaderID),
				PrevLogIndex: int32(prevLogIndex),
				PrevLogTerm:  int32(prevLogTerm),
				Entries:      rpcEntries,
				LeaderCommit: int32(leaderCommit),
			},
		)

		conn.Close()
		cancel()

		if err != nil {
			return fmt.Errorf(
				"AppendEntries to peer %d failed: %w",
				peerID,
				err,
			)
		}

		if int(response.Term) > term {
			n.mu.Lock()

			if int(response.Term) > n.CurrentTerm {
				oldTerm := n.CurrentTerm
				oldVote := n.VotedFor
				oldState := n.State
				oldVotes := n.VotesReceived

				n.CurrentTerm = int(response.Term)
				n.VotedFor = -1
				n.State = Follower
				n.VotesReceived = make(map[int]bool)

				if err := n.persistLocked(); err != nil {
					n.CurrentTerm = oldTerm
					n.VotedFor = oldVote
					n.State = oldState
					n.VotesReceived = oldVotes

					n.mu.Unlock()

					return fmt.Errorf(
						"failed to persist higher term: %w",
						err,
					)
				}
			}

			n.mu.Unlock()

			return fmt.Errorf(
				"peer %d has a higher term",
				peerID,
			)
		}

		if response.Success {
			n.mu.Lock()

			if n.State != Leader || n.CurrentTerm != term {
				n.mu.Unlock()
				return fmt.Errorf("leadership changed during replication")
			}

			match := prevLogIndex + len(entries)

			n.matchIndex[peerID] = match
			n.nextIndex[peerID] = match + 1

			// Check whether a majority has replicated an entry.
			committed, commitErr := n.advanceCommitIndexLocked()

			n.mu.Unlock()

			if commitErr != nil {
				return commitErr
			}

			// Apply newly committed entries to the LSM storage.
			if committed {
				if err := n.ApplyCommittedEntries(); err != nil {
					return fmt.Errorf(
						"failed to apply committed entries: %w",
						err,
					)
				}
			}

			return nil
		}

		// The follower rejected this log position.
		// Try an earlier position on the next attempt.
		n.mu.Lock()

		if n.State != Leader || n.CurrentTerm != term {
			n.mu.Unlock()
			return fmt.Errorf("leadership changed during replication")
		}

		currentNext := n.nextIndex[peerID]

		if currentNext <= 0 {
			n.mu.Unlock()
			return fmt.Errorf(
				"peer %d rejected replication at the beginning of the log",
				peerID,
			)
		}

		n.nextIndex[peerID] = currentNext - 1

		n.mu.Unlock()
	}

	return fmt.Errorf(
		"replication to peer %d exceeded retry limit",
		peerID,
	)
}
