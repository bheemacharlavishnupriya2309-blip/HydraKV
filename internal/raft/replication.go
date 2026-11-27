package raft

import "time"

type AppendEntriesRequest struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesResponse struct {
	Term    int
	Success bool
}

// ReplicateEntries handles incoming Raft AppendEntries requests.
// Changes are persisted before a successful response is returned.
func (n *Node) ReplicateEntries(args AppendEntriesRequest) AppendEntriesResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := AppendEntriesResponse{
		Term:    n.CurrentTerm,
		Success: false,
	}

	// Reject requests from an older term.
	if args.Term < n.CurrentTerm || args.Term < 0 {
		return reply
	}

	// Validate the previous log index.
	if args.PrevLogIndex < -1 {
		return reply
	}

	if args.PrevLogIndex >= 0 {
		if args.PrevLogIndex >= len(n.Log) {
			return reply
		}

		if n.Log[args.PrevLogIndex].Term != args.PrevLogTerm {
			return reply
		}
	}

	// Validate incoming entries before modifying the log.
	previousTerm := args.PrevLogTerm

	for i, entry := range args.Entries {
		expectedIndex := args.PrevLogIndex + 1 + i

		if entry.Index != expectedIndex {
			return reply
		}

		if entry.Term < 0 || entry.Term > args.Term {
			return reply
		}

		if entry.Term < previousTerm {
			return reply
		}

		previousTerm = entry.Term
	}

	// Save the old state so we can roll back if disk persistence fails.
	oldTerm := n.CurrentTerm
	oldVote := n.VotedFor
	oldState := n.State
	oldHeartbeat := n.LastHeartbeat
	oldCommitIndex := n.CommitIndex

	oldLog := append([]LogEntry(nil), n.Log...)

	oldVotes := make(map[int]bool)
	for id, voted := range n.VotesReceived {
		oldVotes[id] = voted
	}

	// Recognize the valid leader.
	if args.Term > n.CurrentTerm {
		n.CurrentTerm = args.Term
		n.VotedFor = -1
		n.VotesReceived = make(map[int]bool)
	}

	n.State = Follower
	n.LastHeartbeat = time.Now()

	// Find and resolve conflicting log entries.
	for i, entry := range args.Entries {
		index := args.PrevLogIndex + 1 + i

		if index >= len(n.Log) {
			n.Log = append(n.Log, args.Entries[i:]...)
			break
		}

		if n.Log[index].Term != entry.Term {
			// Never overwrite an already committed entry.
			if index <= n.CommitIndex {
				n.CurrentTerm = oldTerm
				n.VotedFor = oldVote
				n.State = oldState
				n.LastHeartbeat = oldHeartbeat
				n.CommitIndex = oldCommitIndex
				n.Log = oldLog
				n.VotesReceived = oldVotes

				return reply
			}

			n.Log = n.Log[:index]
			n.Log = append(n.Log, args.Entries[i:]...)
			break
		}
	}

	// Update the commit index.
	if args.LeaderCommit > n.CommitIndex {
		lastLogIndex := len(n.Log) - 1

		if args.LeaderCommit < lastLogIndex {
			n.CommitIndex = args.LeaderCommit
		} else {
			n.CommitIndex = lastLogIndex
		}
	}

	// Persist the updated Raft state before acknowledging success.
	if err := n.persistLocked(); err != nil {
		n.CurrentTerm = oldTerm
		n.VotedFor = oldVote
		n.State = oldState
		n.LastHeartbeat = oldHeartbeat
		n.CommitIndex = oldCommitIndex
		n.Log = oldLog
		n.VotesReceived = oldVotes

		return AppendEntriesResponse{
			Term:    n.CurrentTerm,
			Success: false,
		}
	}

	return AppendEntriesResponse{
		Term:    n.CurrentTerm,
		Success: true,
	}
}
