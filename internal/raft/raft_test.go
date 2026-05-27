package raft_test

import (
	"testing"
	"time"

	"github.com/codedab/raft-kv/internal/raft"
)

// makeCluster spins up n in-memory Raft nodes connected to each other
func makeCluster(t *testing.T, n int) ([]*raft.Node, []chan raft.ApplyMsg) {
	t.Helper()

	ids := make([]string, n)
	addrs := make(map[string]string, n)
	for i := 0; i < n; i++ {
		ids[i] = string(rune('A' + i))
		addrs[ids[i]] = "" // in-process; peers communicate via direct method calls in tests
	}

	nodes := make([]*raft.Node, n)
	chans := make([]chan raft.ApplyMsg, n)
	for i := 0; i < n; i++ {
		chans[i] = make(chan raft.ApplyMsg, 64)
		nodes[i] = raft.NewNode(ids[i], addrs, chans[i], nil)
	}
	// Wire nodes together so they can call each other directly
	for i := 0; i < n; i++ {
		for j := 0; j < n; j++ {
			if i != j {
				nodes[i].ConnectPeerDirect(ids[j], nodes[j])
			}
		}
	}
	return nodes, chans
}

func waitForLeader(t *testing.T, nodes []*raft.Node) *raft.Node {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, n := range nodes {
			_, isLeader := n.GetState()
			if isLeader {
				return n
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("no leader elected within 5s")
	return nil
}

func TestLeaderElection(t *testing.T) {
	nodes, _ := makeCluster(t, 3)
	defer func() {
		for _, n := range nodes {
			n.Kill()
		}
	}()

	leader := waitForLeader(t, nodes)
	if leader == nil {
		t.Fatal("expected a leader")
	}
}

func TestOnlyOneLeader(t *testing.T) {
	nodes, _ := makeCluster(t, 5)
	defer func() {
		for _, n := range nodes {
			n.Kill()
		}
	}()

	waitForLeader(t, nodes)
	time.Sleep(200 * time.Millisecond)

	leaders := 0
	for _, n := range nodes {
		_, isLeader := n.GetState()
		if isLeader {
			leaders++
		}
	}
	if leaders != 1 {
		t.Fatalf("expected 1 leader, got %d", leaders)
	}
}

func TestSubmitAndApply(t *testing.T) {
	nodes, chans := makeCluster(t, 3)
	defer func() {
		for _, n := range nodes {
			n.Kill()
		}
	}()

	leader := waitForLeader(t, nodes)

	cmd := []byte(`{"type":"SET","key":"hello","value":"world"}`)
	idx, _, ok := leader.Submit(cmd)
	if !ok {
		t.Fatal("Submit failed")
	}

	// Wait for all nodes to apply
	for i, ch := range chans {
		select {
		case msg := <-ch:
			if msg.CommandIndex != idx {
				t.Errorf("node %d applied index %d, want %d", i, msg.CommandIndex, idx)
			}
		case <-time.After(3 * time.Second):
			t.Errorf("node %d did not apply command within 3s", i)
		}
	}
}

func TestLeaderFailover(t *testing.T) {
	nodes, _ := makeCluster(t, 3)
	defer func() {
		for _, n := range nodes {
			n.Kill()
		}
	}()

	leader := waitForLeader(t, nodes)
	leader.Kill()

	// Remaining nodes should elect a new leader
	remaining := make([]*raft.Node, 0)
	for _, n := range nodes {
		if n != leader {
			remaining = append(remaining, n)
		}
	}

	newLeader := waitForLeader(t, remaining)
	if newLeader == nil {
		t.Fatal("no new leader after original leader failed")
	}
}
