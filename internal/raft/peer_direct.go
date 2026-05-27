package raft

// DirectPeerClient calls another node's methods directly (for tests)
type DirectPeerClient struct {
	node *Node
}

func (d *DirectPeerClient) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	d.node.RequestVote(args, reply)
	return nil
}

func (d *DirectPeerClient) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	d.node.AppendEntries(args, reply)
	return nil
}

func (d *DirectPeerClient) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) error {
	d.node.InstallSnapshot(args, reply)
	return nil
}

// ConnectPeerDirect wires this node to call peerNode directly (no HTTP hop)
func (n *Node) ConnectPeerDirect(peerID string, peerNode *Node) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.peers[peerID] = &PeerClient{
		id:      peerID,
		address: "",
		direct:  &DirectPeerClient{node: peerNode},
	}
}
