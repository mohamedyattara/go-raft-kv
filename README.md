\# go-raft-kv


A fault-tolerant distributed key-value store built in Go, implementing the Raft consensus algorithm from scratch. Designed to demonstrate real distributed systems engineering — not just theory.

## Demo
> 3-node cluster with live leader election, log replication, and automatic failover.

![Dashboard](dashboard-demo.gif)

## Features

- **Leader election** — randomized timeouts prevent split votes; new leader elected in under 500ms after failure
- **Log replication** — writes replicated to majority before commit; no data loss on leader crash
- **Persistent state** — nodes persist term, vote, and log to disk; survive restarts and rejoin cluster automatically
- **Log reconciliation** — restarted nodes automatically catch up on missed entries via leader-driven sync
- **Fault tolerance** — cluster survives minority node failures (1 of 3, 2 of 5)
- **Observability dashboard** — real-time web UI showing cluster state, leader, term, commit index, and KV store across all nodes
- **Chaos test suite** — 5 automated failure scenarios proving correctness under real failure conditions

## Architecture
```
┌─────────────────────────────────────────────────────┐
│ Client CLI │
│ PUT key value / GET key │
└────────────────────┬────────────────────────────────┘
│ HTTP
┌───────────┼───────────┐
▼ ▼ ▼
┌─────────┐ ┌─────────┐ ┌─────────┐
│ Node 1 │ │ Node 2 │ │ Node 3 │
│:8001 │ │:8002 │ │:8003 │
│ │ │ │ │ │
│ leader? │ │follower?│ │follower?│
└────┬────┘ └────┬────┘ └────┬────┘
│ │ │
└───────────┴───────────┘
```
Raft RPC over HTTP
- RequestVote
- AppendEntries
Each node runs 3 concurrent goroutines:
- **HTTP server** — receives RPCs from peers and commands from clients
- **Election timer** — triggers leader election if no heartbeat received within timeout
- **Heartbeat sender** — leader sends AppendEntries to all followers every 50ms

### Leader Election
Every node starts as a follower with a randomized election timeout (3-4.5s in dev, 150-300ms in prod). If no heartbeat is received before timeout, the node becomes a candidate, increments its term, votes for itself, and requests votes from peers. First candidate to reach majority becomes leader.

### Log Replication
All writes go to the leader. The leader appends the entry to its log, then replicates via AppendEntries RPC. Once a majority confirms, the entry is committed and applied to the KV store. The leader's commit index is piggybacked on heartbeats so followers apply committed entries.

### Fault Tolerance
- **Leader crash** → followers detect missing heartbeat → new election → new leader in <500ms
- **Follower crash** → cluster continues as long as majority alive → restarted node catches up automatically
- **Network partition** → minority partition cannot commit (no majority) → no split brain

### Persistence
On every state change, nodes write `currentTerm`, `votedFor`, and `log` to a JSON file atomically (write-then-rename). On restart, state is restored before rejoining the cluster.

---

## Project Structure
```
go-raft-kv/
├── cmd/
│ ├── node/ # Node entry point (CLI flags: --id, --address, --peers)
│ └── client/ # Client CLI (PUT/GET commands)
├── internal/
│ └── raft/ # Core Raft implementation
│ └── node.go # Node struct, leader election, log replication, RPC handlers
├── tests/
│ └── chaos_test.go # Chaos test suite
├── dashboard.html # Real-time observability dashboard
└── README.md
```

---

## Getting Started

### Prerequisites
- Go 1.21+
- Git

### Run locally

**1. Clone the repo:**
```bash
git clone https://github.com/mohamedyattara/go-raft-kv.git
cd go-raft-kv
```

**2. Start a 3-node cluster (3 separate terminals):**
```bash
# Terminal 1
go run cmd/node/main.go --id=node-1 --address=localhost:8001 --peers=localhost:8002,localhost:8003

# Terminal 2
go run cmd/node/main.go --id=node-2 --address=localhost:8002 --peers=localhost:8001,localhost:8003

# Terminal 3
go run cmd/node/main.go --id=node-3 --address=localhost:8003 --peers=localhost:8001,localhost:8002
```

**3. Send commands:**
```bash
# PUT a value
go run cmd/client/main.go --target=localhost:8001 PUT name Mohamed

# GET a value
go run cmd/client/main.go --target=localhost:8001 GET name
```

**4. Open the dashboard:**

http://localhost:8001


**5. Run chaos tests:**
```bash
go test ./tests/ -v -timeout 120s
```

---

## Design Decisions

**Why Go?**
Go's goroutines and channels map naturally onto Raft's concurrent requirements — election timer, heartbeat sender, and HTTP server all run simultaneously with minimal synchronization overhead.

**Why HTTP over gRPC?**
Simplicity. HTTP makes the system easy to debug (curl any endpoint), easy to demo (browser dashboard), and straightforward to deploy. The performance tradeoff is irrelevant at this scale.

**Why 3-4.5s election timeout in development?**
Allows manual testing without nodes constantly triggering elections while you're typing commands. Production Raft uses 150-300ms.

**Consistency over availability**
When a node can't reach majority (e.g. 2 of 3 nodes down), it stops accepting writes rather than risking split brain. This follows Raft's design — CP not AP.

**Atomic persistence**
State is written to a `.tmp` file then renamed atomically. This prevents corrupted state files if the process crashes mid-write.

---

## Chaos Test Suite

| Test | What it verifies |
|---|---|
| `TestBasicReplication` | PUT committed to leader, verified on all 3 nodes via /status |
| `TestLeaderFailure` | Data survives leader crash, new leader elected, GET succeeds |
| `TestFollowerFailure` | Cluster works with 1 follower down, restarted follower catches up |
| `TestMultiplePuts` | 10 sequential writes all committed and verified correctly |
| `TestLeaderFailureDuringWrite` | No data corruption when leader dies mid-write |

---

## What I'd Do Differently

- **Membership changes** — currently cluster size is fixed at startup; real Raft supports adding/removing nodes dynamically
- **Log compaction (snapshots)** — log grows unbounded; production systems periodically snapshot state and truncate old log entries
- **gRPC transport** — would reduce serialization overhead and provide better type safety for inter-node RPCs
- **Read leases** — currently all reads go to leader; read leases would allow followers to serve reads safely



