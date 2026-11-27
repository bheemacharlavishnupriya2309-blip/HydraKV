package raft

import (
	"sync"
	"time"
)

type NodeState int

const (
	Follower NodeState = iota
	Candidate
	Leader
)

type Node struct {
	mu        sync.Mutex
	applyMu   sync.Mutex
	applyFunc func(LogEntry) error

	ID          int
	State       NodeState
	CurrentTerm int
	VotedFor    int

	Peers []int

	CommitIndex int
	LastApplied int
	Log         []LogEntry

	// Raft leader replication tracking.
	nextIndex  map[int]int
	matchIndex map[int]int

	ElectionTimeout  time.Duration
	HeartbeatTimeout time.Duration

	LastHeartbeat time.Time

	VotesReceived map[int]bool

	// StateFile stores the location of persistent Raft state.
	StateFile string
}

func NewNode(id int, peers []int) *Node {
	peerCopy := make([]int, len(peers))
	copy(peerCopy, peers)

	return &Node{
		ID:               id,
		State:            Follower,
		CurrentTerm:      0,
		VotedFor:         -1,
		Peers:            peerCopy,
		CommitIndex:      -1,
		LastApplied:      -1,
		Log:              make([]LogEntry, 0),
		nextIndex:        make(map[int]int),
		matchIndex:       make(map[int]int),
		ElectionTimeout:  3 * time.Second,
		HeartbeatTimeout: 1 * time.Second,
		LastHeartbeat:    time.Now(),
		VotesReceived:    make(map[int]bool),
		StateFile:        "",
	}
}

func (n *Node) SetState(state NodeState) {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.State = state
}
func (n *Node) GetCommitIndex() int {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.CommitIndex
}
func (n *Node) IsLeader() bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.State == Leader
}

func (n *Node) GetLastApplied() int {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.LastApplied
}

func (n *Node) IsCommittedAndApplied(index int) bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.CommitIndex >= index && n.LastApplied >= index
}
