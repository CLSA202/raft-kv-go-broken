package kvstore

import "errors"

// ErrNotLeader is returned when a write is sent to a non-leader node
var ErrNotLeader = errors.New("not the leader")

// ErrTimeout is returned when a command times out waiting for commitment
var ErrTimeout = errors.New("command timed out")

// ErrKeyNotFound is returned when a key does not exist
var ErrKeyNotFound = errors.New("key not found")
