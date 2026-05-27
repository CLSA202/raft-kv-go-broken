package raft

import "sync"

// NodeState represents the current state of a Raft node
type NodeState int

const (
	Follower NodeState = iota
	Candidate
	Leader
)

func (s NodeState) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// LogEntry represents a single entry in the Raft log
type LogEntry struct {
	Term    int    `json:"term"`
	Index   int    `json:"index"`
	Command []byte `json:"command"`
}

// Command types for the KV store
type CommandType string

const (
	CmdSet    CommandType = "SET"
	CmdDelete CommandType = "DELETE"
)

// KVCommand is the command stored in each log entry
type KVCommand struct {
	Type  CommandType `json:"type"`
	Key   string      `json:"key"`
	Value string      `json:"value,omitempty"`
}

// AppendEntriesArgs is sent by the leader to replicate log entries
type AppendEntriesArgs struct {
	Term         int        `json:"term"`
	LeaderID     string     `json:"leader_id"`
	PrevLogIndex int        `json:"prev_log_index"`
	PrevLogTerm  int        `json:"prev_log_term"`
	Entries      []LogEntry `json:"entries"`
	LeaderCommit int        `json:"leader_commit"`
}

// AppendEntriesReply is the response to AppendEntries
type AppendEntriesReply struct {
	Term          int  `json:"term"`
	Success       bool `json:"success"`
	ConflictIndex int  `json:"conflict_index"`
	ConflictTerm  int  `json:"conflict_term"`
}

// RequestVoteArgs is sent by candidates to gather votes
type RequestVoteArgs struct {
	Term         int    `json:"term"`
	CandidateID  string `json:"candidate_id"`
	LastLogIndex int    `json:"last_log_index"`
	LastLogTerm  int    `json:"last_log_term"`
}

// RequestVoteReply is the response to RequestVote
type RequestVoteReply struct {
	Term        int  `json:"term"`
	VoteGranted bool `json:"vote_granted"`
}

// InstallSnapshotArgs is used for log compaction
type InstallSnapshotArgs struct {
	Term              int    `json:"term"`
	LeaderID          string `json:"leader_id"`
	LastIncludedIndex int    `json:"last_included_index"`
	LastIncludedTerm  int    `json:"last_included_term"`
	Data              []byte `json:"data"`
}

// InstallSnapshotReply is the response to InstallSnapshot
type InstallSnapshotReply struct {
	Term int `json:"term"`
}

// ApplyMsg is sent to the state machine when a log entry is committed
type ApplyMsg struct {
	CommandValid bool
	Command      []byte
	CommandIndex int
	CommandTerm  int

	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

// Snapshot holds the state machine snapshot data
type Snapshot struct {
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

// PeerInfo holds connection info for a peer
type PeerInfo struct {
	ID      string
	Address string
	mu      sync.Mutex
}
