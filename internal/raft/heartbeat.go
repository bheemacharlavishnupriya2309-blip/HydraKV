package raft

import "time"

type AppendEntriesArgs struct {
	Term     int
	LeaderID int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

// HandleHeartbeat processes a heartbeat from the Leader.
func (n *Node) HandleHeartbeat(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := AppendEntriesReply{
		Term:    n.CurrentTerm,
		Success: false,
	}

	// Reject an older Leader.
	if args.Term < n.CurrentTerm {
		return reply
	}

	// Update term if the Leader has a newer term.
	if args.Term > n.CurrentTerm {
		n.CurrentTerm = args.Term
		n.VotedFor = -1
	}

	// Recognize the Leader and reset election timeout.
	n.State = Follower
	n.LastHeartbeat = time.Now()

	reply.Term = n.CurrentTerm
	reply.Success = true

	return reply
}
