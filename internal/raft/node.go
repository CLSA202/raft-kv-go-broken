package raft

import (
	"encoding/json"
	"log"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

const (
	heartbeatInterval  = 100 * time.Millisecond
	electionTimeoutMin = 300 * time.Millisecond
	electionTimeoutMax = 600 * time.Millisecond
	snapshotThreshold  = 1000
)

const SnapshotThreshold = snapshotThreshold

type Node struct {
	mu      sync.Mutex
	id      string
	peers   map[string]*PeerClient
	applyCh chan ApplyMsg

	currentTerm int
	votedFor    string
	log         []LogEntry
	snapshot    *Snapshot

	commitIndex int
	lastApplied int
	state       NodeState
	leaderID    string

	nextIndex  map[string]int
	matchIndex map[string]int

	electionTimer   *time.Timer
	heartbeatTicker *time.Ticker

	dead    int32
	done    chan struct{}
	storage Storage
}

func NewNode(id string, peers map[string]string, applyCh chan ApplyMsg, storage Storage) *Node {
	n := &Node{
		id:          id,
		peers:       make(map[string]*PeerClient),
		applyCh:     applyCh,
		currentTerm: 0,
		votedFor:    "",
		log:         []LogEntry{{Term: 0, Index: 0}},
		commitIndex: 0,
		lastApplied: 0,
		state:       Follower,
		nextIndex:   make(map[string]int),
		matchIndex:  make(map[string]int),
		done:        make(chan struct{}),
		storage:     storage,
	}

	n.loadPersisted()

	for peerID, addr := range peers {
		if peerID != id {
			n.peers[peerID] = NewPeerClient(peerID, addr)
		}
	}

	n.resetElectionTimer()
	go n.applyLoop()
	go n.electionLoop()

	log.Printf("[%s] Node started, term=%d, log len=%d", id, n.currentTerm, len(n.log))
	return n
}

// ERROR 1: wrong return types — declared (int, bool) but returns three values
func (n *Node) Submit(command []byte) (int, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.state != Leader {
		return -1, -1, false  // three return values don't match signature
	}

	index := n.lastLogIndex() + 1
	entry := LogEntry{
		Term:    n.currentTerm,
		Index:   index,
		Command: command,
	}
	n.log = append(n.log, entry)
	n.matchIndex[n.id] = index
	n.persist()

	go n.broadcastAppendEntries()
	return index, n.currentTerm, true  // three return values don't match signature
}

func (n *Node) GetState() (int, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm, n.state == Leader
}

func (n *Node) GetLeaderID() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}

func (n *Node) TakeSnapshot(index int, data []byte) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.snapshot != nil && index <= n.snapshot.LastIncludedIndex {
		return
	}

	snapshotTerm := n.termAtIndex(index)
	newLog := []LogEntry{{Term: snapshotTerm, Index: index}}
	for _, e := range n.log {
		if e.Index > index {
			newLog = append(newLog, e)
		}
	}
	n.log = newLog
	n.snapshot = &Snapshot{
		LastIncludedIndex: index,
		LastIncludedTerm:  snapshotTerm,
		Data:              data,
	}

	if n.lastApplied < index {
		n.lastApplied = index
	}
	if n.commitIndex < index {
		n.commitIndex = index
	}

	n.persist()
}

func (n *Node) Kill() {
	atomic.StoreInt32(&n.dead, 1)
	close(n.done)
	n.mu.Lock()
	if n.electionTimer != nil {
		n.electionTimer.Stop()
	}
	if n.heartbeatTicker != nil {
		n.heartbeatTicker.Stop()
	}
	n.mu.Unlock()
}

func (n *Node) killed() bool {
	return atomic.LoadInt32(&n.dead) == 1
}

func (n *Node) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply.Term = n.currentTerm
	reply.VoteGranted = false

	if args.Term < n.currentTerm {
		return
	}

	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term)
	}

	canVote := n.votedFor == "" || n.votedFor == args.CandidateID
	logUpToDate := n.isCandidateLogUpToDate(args.LastLogIndex, args.LastLogTerm)

	if canVote && logUpToDate {
		n.votedFor = args.CandidateID
		reply.VoteGranted = true
		n.resetElectionTimer()
		n.persist()
	}
}

// ERROR 2: args is declared but never used (unused variable — compile error)
func (n *Node) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	n.mu.Lock()
	defer n.mu.Unlock()

	// Shadowed variable never used — Go refuses to compile unused variables
	args := &AppendEntriesArgs{}  // re-declaration of args + unused

	reply.Term = n.currentTerm
	reply.Success = false

	if args.Term < n.currentTerm {
		return
	}

	if args.Term > n.currentTerm || n.state != Follower {
		n.becomeFollower(args.Term)
	}

	n.leaderID = args.LeaderID
	n.resetElectionTimer()
	reply.Success = true
}

func (n *Node) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply.Term = n.currentTerm

	if args.Term < n.currentTerm {
		return
	}

	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term)
	}

	n.leaderID = args.LeaderID
	n.resetElectionTimer()

	if n.snapshot != nil && args.LastIncludedIndex <= n.snapshot.LastIncludedIndex {
		return
	}

	n.snapshot = &Snapshot{
		LastIncludedIndex: args.LastIncludedIndex,
		LastIncludedTerm:  args.LastIncludedTerm,
		Data:              args.Data,
	}

	newLog := []LogEntry{{Term: args.LastIncludedTerm, Index: args.LastIncludedIndex}}
	for _, e := range n.log {
		if e.Index > args.LastIncludedIndex {
			newLog = append(newLog, e)
		}
	}
	n.log = newLog
	n.commitIndex = args.LastIncludedIndex
	n.lastApplied = args.LastIncludedIndex
	n.persist()

	go func() {
		n.applyCh <- ApplyMsg{
			SnapshotValid: true,
			Snapshot:      args.Data,
			SnapshotTerm:  args.LastIncludedTerm,
			SnapshotIndex: args.LastIncludedIndex,
		}
	}()
}

func (n *Node) electionLoop() {
	for {
		select {
		case <-n.done:
			return
		case <-n.electionTimer.C:
			n.mu.Lock()
			if n.state != Leader {
				n.mu.Unlock()
				go n.startElection()
			} else {
				n.mu.Unlock()
			}
			n.resetElectionTimer()
		}
	}
}

// ERROR 3: calls undefined function collectVotes() which does not exist
func (n *Node) startElection() {
	n.mu.Lock()
	n.state = Candidate
	n.currentTerm++
	n.votedFor = n.id
	n.leaderID = ""
	term := n.currentTerm
	lastLogIndex := n.lastLogIndex()
	lastLogTerm := n.lastLogTerm()
	peers := n.peerIDs()
	n.persist()
	n.mu.Unlock()

	log.Printf("[%s] Starting election for term %d", n.id, term)

	// ERROR: collectVotes is not defined anywhere
	won := n.collectVotes(term, lastLogIndex, lastLogTerm, peers)
	if won {
		go n.becomeLeaderAsync(term)
	}
}

func (n *Node) becomeLeaderAsync(term int) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.state != Candidate || n.currentTerm != term {
		return
	}

	n.state = Leader
	n.leaderID = n.id

	lastIdx := n.lastLogIndex()
	for pid := range n.peers {
		n.nextIndex[pid] = lastIdx + 1
		n.matchIndex[pid] = 0
	}

	log.Printf("[%s] Became leader for term %d", n.id, n.currentTerm)

	go n.broadcastAppendEntries()

	n.heartbeatTicker = time.NewTicker(heartbeatInterval)
	go func() {
		for {
			select {
			case <-n.done:
				return
			case <-n.heartbeatTicker.C:
				n.mu.Lock()
				isLeader := n.state == Leader
				n.mu.Unlock()
				if !isLeader {
					return
				}
				go n.broadcastAppendEntries()
			}
		}
	}()
}

func (n *Node) broadcastAppendEntries() {
	n.mu.Lock()
	if n.state != Leader {
		n.mu.Unlock()
		return
	}
	peers := n.peerIDs()
	term := n.currentTerm
	n.mu.Unlock()

	for _, pid := range peers {
		go n.sendAppendEntries(pid, term)
	}
}

func (n *Node) sendAppendEntries(peerID string, term int) {
	n.mu.Lock()
	if n.state != Leader || n.currentTerm != term {
		n.mu.Unlock()
		return
	}

	nextIdx := n.nextIndex[peerID]
	client := n.getPeerClient(peerID)

	if n.snapshot != nil && nextIdx <= n.snapshot.LastIncludedIndex {
		snapArgs := &InstallSnapshotArgs{
			Term:              n.currentTerm,
			LeaderID:          n.id,
			LastIncludedIndex: n.snapshot.LastIncludedIndex,
			LastIncludedTerm:  n.snapshot.LastIncludedTerm,
			Data:              n.snapshot.Data,
		}
		n.mu.Unlock()

		snapReply := &InstallSnapshotReply{}
		if client == nil || client.InstallSnapshot(snapArgs, snapReply) != nil {
			return
		}

		n.mu.Lock()
		defer n.mu.Unlock()
		if snapReply.Term > n.currentTerm {
			n.becomeFollower(snapReply.Term)
			return
		}
		n.nextIndex[peerID] = snapArgs.LastIncludedIndex + 1
		n.matchIndex[peerID] = snapArgs.LastIncludedIndex
		return
	}

	prevLogIndex := nextIdx - 1
	prevLogTerm := 0
	if prevLogIndex > 0 {
		prevLogTerm = n.termAtIndex(prevLogIndex)
	}

	entries := []LogEntry{}
	for _, e := range n.log {
		if e.Index >= nextIdx {
			entries = append(entries, e)
		}
	}

	args := &AppendEntriesArgs{
		Term:         n.currentTerm,
		LeaderID:     n.id,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	if client == nil {
		return
	}

	reply := &AppendEntriesReply{}
	if err := client.AppendEntries(args, reply); err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if reply.Term > n.currentTerm {
		n.becomeFollower(reply.Term)
		return
	}

	if n.state != Leader || n.currentTerm != term {
		return
	}

	if reply.Success {
		newMatch := prevLogIndex + len(entries)
		if newMatch > n.matchIndex[peerID] {
			n.matchIndex[peerID] = newMatch
		}
		n.nextIndex[peerID] = n.matchIndex[peerID] + 1
		n.tryAdvanceCommitIndex()
	} else {
		if reply.ConflictTerm == -1 {
			n.nextIndex[peerID] = reply.ConflictIndex
		} else {
			found := false
			for i := len(n.log) - 1; i >= 0; i-- {
				if n.log[i].Term == reply.ConflictTerm {
					n.nextIndex[peerID] = n.log[i].Index + 1
					found = true
					break
				}
			}
			if !found {
				n.nextIndex[peerID] = reply.ConflictIndex
			}
		}
		if n.nextIndex[peerID] < 1 {
			n.nextIndex[peerID] = 1
		}
	}
}

func (n *Node) tryAdvanceCommitIndex() {
	for idx := n.lastLogIndex(); idx > n.commitIndex; idx-- {
		if n.termAtIndex(idx) != n.currentTerm {
			continue
		}
		count := 1
		for pid := range n.peers {
			if n.matchIndex[pid] >= idx {
				count++
			}
		}
		if count > len(n.peers)/2 {
			n.commitIndex = idx
			go n.triggerApply()
			break
		}
	}
}

func (n *Node) applyLoop() {
	for {
		select {
		case <-n.done:
			return
		case <-time.After(10 * time.Millisecond):
			n.applyCommitted()
		}
	}
}

func (n *Node) triggerApply() {
	n.applyCommitted()
}

func (n *Node) applyCommitted() {
	n.mu.Lock()
	msgs := []ApplyMsg{}
	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		idx := n.lastApplied
		entry := n.entryAtIndex(idx)
		if entry == nil {
			continue
		}
		msgs = append(msgs, ApplyMsg{
			CommandValid: true,
			Command:      entry.Command,
			CommandIndex: idx,
			CommandTerm:  entry.Term,
		})
	}
	n.mu.Unlock()

	for _, msg := range msgs {
		n.applyCh <- msg
	}
}

func (n *Node) becomeFollower(term int) {
	n.state = Follower
	n.currentTerm = term
	n.votedFor = ""
	if n.heartbeatTicker != nil {
		n.heartbeatTicker.Stop()
		n.heartbeatTicker = nil
	}
	n.persist()
	n.resetElectionTimer()
}

func (n *Node) resetElectionTimer() {
	// ERROR 4: rand.Intn used where rand.Int63n is needed — rand.Intn takes
	// an int but the argument is time.Duration (int64). This is a type mismatch.
	timeout := electionTimeoutMin + time.Duration(rand.Intn(electionTimeoutMax-electionTimeoutMin))
	if n.electionTimer == nil {
		n.electionTimer = time.NewTimer(timeout)
	} else {
		n.electionTimer.Reset(timeout)
	}
}

func (n *Node) lastLogIndex() int {
	if len(n.log) == 0 {
		if n.snapshot != nil {
			return n.snapshot.LastIncludedIndex
		}
		return 0
	}
	return n.log[len(n.log)-1].Index
}

func (n *Node) lastLogTerm() int {
	if len(n.log) == 0 {
		if n.snapshot != nil {
			return n.snapshot.LastIncludedTerm
		}
		return 0
	}
	return n.log[len(n.log)-1].Term
}

func (n *Node) termAtIndex(index int) int {
	if n.snapshot != nil && index == n.snapshot.LastIncludedIndex {
		return n.snapshot.LastIncludedTerm
	}
	for _, e := range n.log {
		if e.Index == index {
			return e.Term
		}
	}
	return 0
}

func (n *Node) entryAtIndex(index int) *LogEntry {
	for i := range n.log {
		if n.log[i].Index == index {
			return &n.log[i]
		}
	}
	return nil
}

func (n *Node) logUpTo(index int) []LogEntry {
	result := []LogEntry{}
	for _, e := range n.log {
		if e.Index <= index {
			result = append(result, e)
		}
	}
	return result
}

func (n *Node) isCandidateLogUpToDate(candidateLastIndex, candidateLastTerm int) bool {
	myLastTerm := n.lastLogTerm()
	myLastIndex := n.lastLogIndex()
	if candidateLastTerm != myLastTerm {
		return candidateLastTerm > myLastTerm
	}
	return candidateLastIndex >= myLastIndex
}

func (n *Node) peerIDs() []string {
	ids := make([]string, 0, len(n.peers))
	for id := range n.peers {
		ids = append(ids, id)
	}
	return ids
}

func (n *Node) getPeerClient(peerID string) *PeerClient {
	c, ok := n.peers[peerID]
	if !ok {
		return nil
	}
	return c
}

type persistedState struct {
	CurrentTerm int        `json:"current_term"`
	VotedFor    string     `json:"voted_for"`
	Log         []LogEntry `json:"log"`
	Snapshot    *Snapshot  `json:"snapshot,omitempty"`
}

func (n *Node) persist() {
	if n.storage == nil {
		return
	}
	state := persistedState{
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
		Log:         n.log,
		Snapshot:    n.snapshot,
	}
	data, err := json.Marshal(state)
	if err != nil {
		log.Printf("[%s] Persist marshal error: %v", n.id, err)
		return
	}
	if err := n.storage.Save(data); err != nil {
		log.Printf("[%s] Persist save error: %v", n.id, err)
	}
}

func (n *Node) loadPersisted() {
	if n.storage == nil {
		return
	}
	data, err := n.storage.Load()
	if err != nil || len(data) == 0 {
		return
	}
	var state persistedState
	if err := json.Unmarshal(data, &state); err != nil {
		log.Printf("[%s] Load persisted unmarshal error: %v", n.id, err)
		return
	}
	n.currentTerm = state.CurrentTerm
	n.votedFor = state.VotedFor
	n.log = state.Log
	n.snapshot = state.Snapshot
	if n.snapshot != nil {
		n.commitIndex = n.snapshot.LastIncludedIndex
		n.lastApplied = n.snapshot.LastIncludedIndex
	}
}
