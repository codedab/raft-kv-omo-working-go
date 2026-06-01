# raft-kv — Distributed Key-Value Store with Raft Consensus

A fault-tolerant key-value store built on a from-scratch implementation of the [Raft consensus algorithm](https://raft.github.io/raft.pdf) in Go.

## Architecture

```
cmd/node/          — HTTP server + main entry point
internal/raft/     — Raft consensus engine (election, replication, commit)
internal/store/    — KV state machine (applies committed log entries)
```

### Raft implementation

**Leader election** — Every node runs an election timer with a randomised timeout (150–300 ms). When the timer fires without a heartbeat, the node increments its term, votes for itself, and sends `RequestVote` RPCs to all peers in parallel. A node becomes leader once it receives a majority of votes. Randomised timeouts prevent persistent split-votes.

**Log replication** — The leader appends client commands to its log and immediately sends `AppendEntries` RPCs to all followers. Once a majority acknowledges an entry, `commitIndex` advances and the `applyLoop` delivers the entry to the KV state machine via `ApplyCh`.

**Critical invariant — no mutex held while sending to `ApplyCh`** — The `applyLoop` collects entries to apply under the lock, then releases the lock before sending to the channel. This prevents deadlock during high-volume write workloads where the channel could otherwise back up while the mutex is held.

**Heartbeats** — The leader sends `AppendEntries` (possibly empty) every 50 ms to suppress follower election timeouts.

**Back-tracking on conflict** — On an `AppendEntries` rejection, the leader uses `ConflictIndex` to jump backwards efficiently rather than decrementing one entry at a time.

## HTTP API

| Method | Path | Request body | Response | Notes |
|--------|------|--------------|----------|-------|
| `GET` | `/status` | — | `{"leader": bool, "leader_id": "...", "term": int}` | |
| `PUT` | `/kv/{key}` | `{"value": "..."}` | `200 OK` | Blocks until committed by majority |
| `GET` | `/kv/{key}` | — | `{"value": "..."}` | `404` if key not found |

Writes through a non-leader return `503 Service Unavailable`. The harness discovers the leader via `/status` and writes directly to it.

Internal Raft RPCs use `POST /raft/request-vote` and `POST /raft/append-entries`.

## Building

```bash
go build -o raft-kv ./cmd/node
```

## Running a 3-node cluster

Open three terminals:

```bash
./raft-kv 127.0.0.1:19001 127.0.0.1:19002 127.0.0.1:19003
./raft-kv 127.0.0.1:19002 127.0.0.1:19001 127.0.0.1:19003
./raft-kv 127.0.0.1:19003 127.0.0.1:19001 127.0.0.1:19002
```

The first argument is the node's own address; subsequent arguments are peers.

## Issuing reads and writes

```bash
# Write
curl -X PUT http://127.0.0.1:19001/kv/mykey \
     -H 'Content-Type: application/json' \
     -d '{"value":"hello"}'

# Read (from any node)
curl http://127.0.0.1:19002/kv/mykey

# Check cluster status
curl http://127.0.0.1:19001/status
```

## Design decisions

- **No external dependencies** — pure Go standard library. No Raft library; the algorithm is implemented directly.
- **In-memory store** — state is not persisted to disk across restarts (persistence would require durable log storage and snapshot/restore, which are beyond the scope of this implementation).
- **Single mutex per node** — all Raft state is protected by one `sync.Mutex`. The apply path releases the mutex before channel sends to avoid the classic Raft deadlock.
