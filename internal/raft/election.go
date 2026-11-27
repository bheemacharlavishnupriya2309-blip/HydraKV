package raft

import (
	"fmt"
	"time"
)

type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// RequestVote handles an in-memory vote request.
func (n *Node) RequestVote(args RequestVoteArgs) RequestVoteReply {
	reply, _ := n.RequestVoteDurable(args)
	return reply
}

// RequestVoteDurable saves voting information before granting a vote.
func (n *Node) RequestVoteDurable(args RequestVoteArgs) (RequestVoteReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := RequestVoteReply{
		Term:        n.CurrentTerm,
		VoteGranted: false,
	}

	if args.Term < n.CurrentTerm {
		return reply, nil
	}

	oldTerm := n.CurrentTerm
	oldVote := n.VotedFor
	oldState := n.State
	oldHeartbeat := n.LastHeartbeat
	oldVotes := make(map[int]bool)

	for id, voted := range n.VotesReceived {
		oldVotes[id] = voted
	}

	if args.Term > n.CurrentTerm {
		n.CurrentTerm = args.Term
		n.State = Follower
		n.VotedFor = -1
		n.VotesReceived = make(map[int]bool)
	}

	reply.Term = n.CurrentTerm

	lastLogIndex := len(n.Log) - 1
	lastLogTerm := 0

	if lastLogIndex >= 0 {
		lastLogTerm = n.Log[lastLogIndex].Term
	}

	logIsUpToDate := args.LastLogTerm > lastLogTerm ||
		(args.LastLogTerm == lastLogTerm &&
			args.LastLogIndex >= lastLogIndex)

	if (n.VotedFor == -1 || n.VotedFor == args.CandidateID) &&
		logIsUpToDate {

		n.VotedFor = args.CandidateID
		n.State = Follower
		n.LastHeartbeat = time.Now()

		if err := n.persistLocked(); err != nil {
			n.CurrentTerm = oldTerm
			n.VotedFor = oldVote
			n.State = oldState
			n.LastHeartbeat = oldHeartbeat
			n.VotesReceived = oldVotes

			return RequestVoteReply{
				Term:        oldTerm,
				VoteGranted: false,
			}, err
		}

		reply.VoteGranted = true

	} else if args.Term > oldTerm {
		if err := n.persistLocked(); err != nil {
			n.CurrentTerm = oldTerm
			n.VotedFor = oldVote
			n.State = oldState
			n.LastHeartbeat = oldHeartbeat
			n.VotesReceived = oldVotes

			return RequestVoteReply{
				Term:        oldTerm,
				VoteGranted: false,
			}, err
		}
	}

	return reply, nil
}

// StartElection is retained for compatibility with existing code.
func (n *Node) StartElection() RequestVoteArgs {
	args, _ := n.StartElectionDurable()
	return args
}

// StartElectionDurable saves the new term and self-vote before
// returning the election request.
func (n *Node) StartElectionDurable() (RequestVoteArgs, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	oldTerm := n.CurrentTerm
	oldVote := n.VotedFor
	oldState := n.State
	oldHeartbeat := n.LastHeartbeat
	oldVotes := make(map[int]bool)

	for id, voted := range n.VotesReceived {
		oldVotes[id] = voted
	}

	n.State = Candidate
	n.CurrentTerm++
	n.VotedFor = n.ID
	n.LastHeartbeat = time.Now()

	n.VotesReceived = make(map[int]bool)
	n.VotesReceived[n.ID] = true

	lastLogIndex := len(n.Log) - 1
	lastLogTerm := 0

	if lastLogIndex >= 0 {
		lastLogTerm = n.Log[lastLogIndex].Term
	}

	args := RequestVoteArgs{
		Term:         n.CurrentTerm,
		CandidateID:  n.ID,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
	}

	if err := n.persistLocked(); err != nil {
		n.CurrentTerm = oldTerm
		n.VotedFor = oldVote
		n.State = oldState
		n.LastHeartbeat = oldHeartbeat
		n.VotesReceived = oldVotes

		return RequestVoteArgs{}, fmt.Errorf(
			"failed to persist election state: %w", err,
		)
	}

	return args, nil
}

// RecordVote records a vote received from another node.
func (n *Node) RecordVote(term int, voterID int, voteGranted bool) bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	isPeer := false

	for _, peer := range n.Peers {
		if peer == voterID {
			isPeer = true
			break
		}
	}

	if !isPeer {
		return false
	}

	if term > n.CurrentTerm {
		oldTerm := n.CurrentTerm
		oldVote := n.VotedFor
		oldState := n.State
		oldVotes := n.VotesReceived

		n.CurrentTerm = term
		n.State = Follower
		n.VotedFor = -1
		n.VotesReceived = make(map[int]bool)

		if err := n.persistLocked(); err != nil {
			n.CurrentTerm = oldTerm
			n.VotedFor = oldVote
			n.State = oldState
			n.VotesReceived = oldVotes
			return false
		}

		return false
	}

	if n.State != Candidate || term != n.CurrentTerm {
		return false
	}

	if !voteGranted {
		return false
	}

	if n.VotesReceived[voterID] {
		return false
	}

	n.VotesReceived[voterID] = true

	// Calculate the majority required to elect a leader.
	majority := (len(n.Peers)+1)/2 + 1

	if len(n.VotesReceived) >= majority {
		n.State = Leader

		// Initialize replication indexes for every follower.
		n.nextIndex = make(map[int]int)
		n.matchIndex = make(map[int]int)

		for _, peerID := range n.Peers {
			n.nextIndex[peerID] = len(n.Log)
			n.matchIndex[peerID] = -1
		}

		fmt.Printf(
			"Node %d became leader in term %d\n",
			n.ID,
			n.CurrentTerm,
		)

		return true
	}

	return false
}
