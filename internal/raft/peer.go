package raft

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

const rpcTimeout = 200 * time.Millisecond

// peerTransport abstracts HTTP vs direct in-process calls
type peerTransport interface {
	RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error
	AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error
	InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) error
}

// PeerClient is an HTTP client for sending RPCs to a peer
type PeerClient struct {
	id      string
	address string
	client  *http.Client
	direct  peerTransport // non-nil in tests
}

// NewPeerClient creates a client that talks to a peer at the given HTTP address
func NewPeerClient(id, address string) *PeerClient {
	return &PeerClient{
		id:      id,
		address: address,
		client: &http.Client{
			Timeout: rpcTimeout,
		},
	}
}

func (c *PeerClient) call(method string, args, reply interface{}) error {
	body, err := json.Marshal(args)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}

	url := fmt.Sprintf("%s/raft/%s", c.address, method)
	resp, err := c.client.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("post: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("rpc %s returned status %d", method, resp.StatusCode)
	}

	return json.NewDecoder(resp.Body).Decode(reply)
}

func (c *PeerClient) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	if c.direct != nil {
		return c.direct.RequestVote(args, reply)
	}
	return c.call("request-vote", args, reply)
}

func (c *PeerClient) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	if c.direct != nil {
		return c.direct.AppendEntries(args, reply)
	}
	return c.call("append-entries", args, reply)
}

func (c *PeerClient) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) error {
	if c.direct != nil {
		return c.direct.InstallSnapshot(args, reply)
	}
	return c.call("install-snapshot", args, reply)
}
