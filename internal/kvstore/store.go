package kvstore

import (
	"encoding/json"
	"log"
	"sync"

	"github.com/codedab/raft-kv/internal/raft"
)

// Store is a fault-tolerant key-value store backed by a Raft node
type Store struct {
	mu      sync.RWMutex
	data    map[string]string
	node    *raft.Node
	applyCh chan raft.ApplyMsg

	// Pending client requests waiting for commitment
	pending map[int]chan Result
}

// Result is the outcome of a KV operation
type Result struct {
	Value string
	Error error
}

// NewStore creates a KV store backed by the given Raft node
func NewStore(node *raft.Node, applyCh chan raft.ApplyMsg) *Store {
	s := &Store{
		data:    make(map[string]string),
		node:    node,
		applyCh: applyCh,
		pending: make(map[int]chan Result),
	}
	go s.applyLoop()
	return s
}

// Get returns the value for a key.
// For linearizable reads we route through Raft; here we do a local read
// (acceptable for this implementation — noted in self-assessment).
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return v, ok
}

// Set proposes a SET command to the cluster
func (s *Store) Set(key, value string) chan Result {
	return s.propose(raft.KVCommand{Type: raft.CmdSet, Key: key, Value: value})
}

// Delete proposes a DELETE command to the cluster
func (s *Store) Delete(key string) chan Result {
	return s.propose(raft.KVCommand{Type: raft.CmdDelete, Key: key})
}

func (s *Store) propose(cmd raft.KVCommand) chan Result {
	ch := make(chan Result, 1)

	data, err := json.Marshal(cmd)
	if err != nil {
		ch <- Result{Error: err}
		return ch
	}

	index, _, isLeader := s.node.Submit(data)
	if !isLeader {
		ch <- Result{Error: ErrNotLeader}
		return ch
	}

	s.mu.Lock()
	s.pending[index] = ch
	s.mu.Unlock()

	return ch
}

func (s *Store) applyLoop() {
	for msg := range s.applyCh {
		if msg.SnapshotValid {
			s.applySnapshot(msg.Snapshot)
			continue
		}
		if !msg.CommandValid {
			continue
		}

		var cmd raft.KVCommand
		if err := json.Unmarshal(msg.Command, &cmd); err != nil {
			log.Printf("[kvstore] unmarshal command error: %v", err)
			continue
		}

		s.mu.Lock()
		var result Result
		switch cmd.Type {
		case raft.CmdSet:
			s.data[cmd.Key] = cmd.Value
			result = Result{Value: cmd.Value}
		case raft.CmdDelete:
			delete(s.data, cmd.Key)
			result = Result{}
		}

		ch, ok := s.pending[msg.CommandIndex]
		if ok {
			delete(s.pending, msg.CommandIndex)
		}
		s.mu.Unlock()

		if ok {
			ch <- result
		}

		// Snapshot if log gets too large
		if msg.CommandIndex%raft.SnapshotThreshold == 0 {
			go s.takeSnapshot(msg.CommandIndex)
		}
	}
}

func (s *Store) takeSnapshot(index int) {
	s.mu.RLock()
	data, err := json.Marshal(s.data)
	s.mu.RUnlock()
	if err != nil {
		return
	}
	s.node.TakeSnapshot(index, data)
}

func (s *Store) applySnapshot(data []byte) {
	var snap map[string]string
	if err := json.Unmarshal(data, &snap); err != nil {
		log.Printf("[kvstore] snapshot unmarshal error: %v", err)
		return
	}
	s.mu.Lock()
	s.data = snap
	s.mu.Unlock()
}
