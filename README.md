# Distributed Key-Value Store with Raft Consensus

A fault-tolerant distributed key-value store implementing the Raft consensus algorithm from scratch in Go. Supports leader election, log replication, snapshotting, and a clean HTTP API for both clients and internal peer communication.

## Architecture

```
┌────────────────────────────────────────────┐
│              HTTP Server                   │
│  /kv/*   (client API)                      │
│  /raft/* (peer RPC endpoints)              │
└────────────┬───────────────────────────────┘
             │ ApplyMsg channel
┌────────────▼───────────────────────────────┐
│              KV Store (state machine)      │
│  in-memory map[string]string               │
│  triggers snapshotting at log threshold    │
└────────────┬───────────────────────────────┘
             │ Submit / TakeSnapshot
┌────────────▼───────────────────────────────┐
│              Raft Node                     │
│  • Leader election (randomised timeouts)   │
│  • Log replication w/ conflict resolution  │
│  • Snapshotting / InstallSnapshot RPC      │
│  • File-based persistence (atomic rename)  │
└────────────────────────────────────────────┘
```

## Build

```bash
go build -o raft-kv ./cmd/node
```

Requires Go 1.22+. No external dependencies.

## Configuration (Environment Variables)

| Variable  | Default                         | Description                                    |
|-----------|---------------------------------|------------------------------------------------|
| NODE_ID   | `node1`                         | Unique node identifier                         |
| HTTP_ADDR | `:8080`                         | Address to listen on                           |
| DATA_DIR  | `./data`                        | Directory for persisted Raft state             |
| PEERS     | `node1=http://localhost:8080`   | Comma-separated `id=http://addr` pairs         |

## Running a 3-Node Cluster

### Docker Compose (recommended)
```bash
docker compose up --build
```

### Manual (three terminals)
```bash
# Terminal 1
NODE_ID=node1 HTTP_ADDR=:8080 DATA_DIR=./data/node1 \
PEERS="node1=http://localhost:8080,node2=http://localhost:8081,node3=http://localhost:8082" \
./raft-kv

# Terminal 2
NODE_ID=node2 HTTP_ADDR=:8081 DATA_DIR=./data/node2 \
PEERS="node1=http://localhost:8080,node2=http://localhost:8081,node3=http://localhost:8082" \
./raft-kv

# Terminal 3
NODE_ID=node3 HTTP_ADDR=:8082 DATA_DIR=./data/node3 \
PEERS="node1=http://localhost:8080,node2=http://localhost:8081,node3=http://localhost:8082" \
./raft-kv
```

## KV API

### Set a key
```bash
curl -X PUT http://localhost:8080/kv/mykey \
  -H 'Content-Type: application/json' \
  -d '{"value":"hello"}'
```

### Get a key
```bash
curl http://localhost:8080/kv/mykey
```

### Delete a key
```bash
curl -X DELETE http://localhost:8080/kv/mykey
```

### Cluster status
```bash
curl http://localhost:8080/status
# {"leader":true,"leader_id":"node1","term":1}
```

Writes sent to a follower return HTTP 307 with `X-Leader-ID` header so clients can retry against the leader.

## Testing
```bash
go test ./... -race
```

## Design Notes

- No external dependencies — only the Go standard library.
- Raft state (current term, votedFor, log, snapshot) is persisted atomically using write-then-rename.
- Log compaction is triggered automatically every 1 000 committed entries.
- Reads are served locally (stale read trade-off); a full linearizable read would require a read-index round-trip.
