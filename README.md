# go-raft-kv

A fault-tolerant distributed key-value store in Go, implementing the Raft consensus algorithm
from scratch (leader election, log replication, persistence, automatic failover), deployed on
a 3-VM cluster in Azure. Includes a Python LLM agent that uses tool calling to diagnose cluster
failures, evaluated against a fault-injection harness (17/18 correct across six scenarios).

## Demo
> 3-node cluster with live leader election, log replication, and automatic failover.

![Dashboard](dashboard-demo.gif)

## Features

- **Leader election** — randomized timeouts prevent split votes; new leader elected in under 3s after failure
- **Log replication** — writes replicated to majority before commit; no data loss on leader crash
- **Persistent state** — nodes persist term, vote, and log to disk; survive restarts and rejoin cluster automatically
- **Log reconciliation** — restarted nodes automatically catch up on missed entries via leader-driven sync
- **Fault tolerance** — cluster survives minority node failures (1 of 3, 2 of 5)
- **Bounded RPCs** — every node-to-node request has a timeout, so an unreachable peer can't stall the leader
- **Observability dashboard** — real-time web UI showing cluster state, leader, term, commit index, and KV store across all nodes
- **Chaos test suite** — 5 automated failure scenarios proving correctness under real failure conditions
- **Cloud deployment** — runs on 3 Azure Linux VMs as systemd services, with zero-downtime rolling upgrades

## Architecture
```
            ┌─────────────────────────────────────┐
            │             Client CLI              │
            │     PUT key value / GET key         │
            └──────────────────┬──────────────────┘
                               │ HTTP
            ┌──────────────────┼──────────────────┐
            ▼                  ▼                  ▼
       ┌─────────┐        ┌─────────┐        ┌─────────┐
       │ Node 1  │        │ Node 2  │        │ Node 3  │
       │ leader? │◄──────►│follower?│◄──────►│follower?│
       └─────────┘        └─────────┘        └─────────┘
              Raft RPC over HTTP (RequestVote, AppendEntries)
```

Each node runs 3 concurrent goroutines:
- **HTTP server** — receives RPCs from peers and commands from clients
- **Election timer** — triggers leader election if no heartbeat received within timeout
- **Heartbeat sender** — leader sends AppendEntries to all followers every 200ms

### Leader Election
Every node starts as a follower with a randomized election timeout between 1.5 and 2 seconds. If no heartbeat is received before timeout, the node becomes a candidate, increments its term, votes for itself, and requests votes from peers. First candidate to reach majority becomes leader.

### Log Replication
All writes go to the leader. The leader appends the entry to its log, then replicates via AppendEntries RPC. Once a majority confirms, the entry is committed and applied to the KV store. The leader's commit index is piggybacked on heartbeats so followers apply committed entries.

### Fault Tolerance
- **Leader crash** → followers detect missing heartbeat → new election → new leader in <3s
- **Follower crash** → cluster continues as long as majority alive → restarted node catches up automatically
- **Network partition** → minority partition cannot commit (no majority) → no split brain

### Persistence
On every state change, nodes write `currentTerm`, `votedFor`, and `log` to a JSON file atomically (write-then-rename). On restart, state is restored before rejoining the cluster.

---

## Cloud Deployment (Azure)

The cluster runs on three Linux VMs in Azure, communicating over a private network.

```
                 Your laptop (only allowed IP)
                  │ SSH :22     │ HTTP :8001 (dashboard, client)
   ┌──────────────┼─────────────┼──────────────────────────┐
   │  Azure virtual network 10.0.0.0/16  (firewall: NSG)   │
   │                                                        │
   │   raft-node-1          raft-node-2          raft-node-3│
   │   10.0.0.4:8001 ◄────► 10.0.0.5:8001 ◄────► 10.0.0.6  │
   │        Raft RPC over the private network               │
   └────────────────────────────────────────────────────────┘
        VMs placed in an availability set (separate fault domains)
```

- **Private networking:** nodes talk to each other on private IPs; Raft traffic never leaves the virtual network.
- **Firewall:** a network security group allows SSH and port 8001 only from one trusted IP. Everything else from the internet is blocked.
- **Failure isolation:** the VMs are spread across separate fault domains (separate racks, power, and network switches), so one hardware failure takes down at most one node.
- **systemd:** each node runs as a service that starts on boot and restarts automatically 2 seconds after a crash.
- **Rolling upgrades:** new versions are deployed one node at a time, followers first and leader last, so a majority stays up and the cluster keeps serving the whole time.

### Tested on Azure

| Test | Result |
|---|---|
| Replication | `PUT` on the leader appears on all 3 VMs |
| Write to a follower | Rejected with `not_leader` and the current leader's ID |
| Leader restart during rolling upgrade | New leader elected; cluster kept serving |
| Process crash (`kill -9`) | systemd restarted the node ~3s later; state restored from disk |

### Deploy it yourself

```bash
# Build a Linux binary (from Windows PowerShell: $env:GOOS="linux"; $env:GOARCH="amd64")
GOOS=linux GOARCH=amd64 go build -o raftnode ./cmd/node

# Copy the binary and dashboard to each VM, then install as a systemd service
scp raftnode dashboard.html azureuser@<vm-ip>:~/
```

Example unit file (`/etc/systemd/system/raftnode.service`):
```ini
[Service]
User=azureuser
WorkingDirectory=/opt/raftkv
ExecStart=/opt/raftkv/raftnode -id node-1 -address 10.0.0.4:8001 -peers 10.0.0.5:8001,10.0.0.6:8001
Restart=always
RestartSec=2
```

---

## A Bug Local Testing Hid

Moving to real machines exposed a failure mode that never appeared on localhost.

**Locally,** a killed node's operating system immediately answers "connection refused," so failed RPCs return in milliseconds. **On real infrastructure,** a powered-off VM or a network partition doesn't answer at all, so requests hang.

The leader sends heartbeats every 200ms, each in a new goroutine, using Go's default HTTP client, which has no overall request timeout. With an unreachable follower, those requests would never finish. Goroutines and open connections would pile up until the leader ran out of file descriptors and couldn't reach the *healthy* follower either. One dead node could have taken down the whole cluster.

**Fix:** all node-to-node RPCs use a shared `http.Client` with a 150ms timeout. That's well above normal round-trip time and below the 200ms heartbeat interval, so at most one request per dead peer is ever waiting.

The dashboard had the same problem: one hanging `fetch` froze every card during failover, the exact moment worth watching. It now cancels requests after 800ms with `AbortSignal.timeout`.

---

## Project Structure
```
go-raft-kv/
├── cmd/
│   ├── node/        # Node entry point (CLI flags: --id, --address, --peers)
│   └── client/      # Client CLI (PUT/GET commands)
├── internal/
│   └── raft/
│       └── node.go  # Node struct, leader election, log replication, RPC handlers
├── tests/
│   └── chaos_test.go  # Chaos test suite
├── diagnoser/
│   ├── agent.py
│   ├── cluster.py
│   ├── scenarios.py
│   └── eval.py
├── dashboard.html   # Real-time observability dashboard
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

For a remote cluster, pass the node addresses in the URL:
`http://<node-ip>:8001/?nodes=<ip1>:8001,<ip2>:8001,<ip3>:8001`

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

**Why 1.5–2s election timeout and 200ms heartbeat interval?**
The randomized election timeout reduces the likelihood of simultaneous elections and split votes. The 200ms heartbeat interval allows followers to detect a missing leader while giving normal network communication enough time to occur between heartbeats.

**Why a 150ms RPC timeout?**
It has to be longer than a healthy round trip (a few milliseconds, even across VMs) and shorter than the heartbeat interval, so requests to a dead peer never overlap. A single slow heartbeat is harmless: a follower must miss about 7 in a row before its election timeout fires.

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

## LLM Cluster Diagnoser (Python)

An LLM-powered diagnostic agent that investigates failures in the Go Raft cluster using tool calling. A Python harness launches the cluster, injects faults, and evaluates the agent's diagnosis against known ground truth.

### How It Works

- **Tool calling:** The LLM can request `get_status(node)` to inspect node health and `get_recent_logs(node, n)` to investigate recent events.
- **Diagnosis:** The agent classifies cluster conditions into five categories: `no_fault`, `follower_crash`, `leader_crash`, `quorum_lost`, and `hung_node`.
- **Fault injection:** A Python harness starts a three-node cluster and injects failures by killing or suspending node processes.
- **Evaluation:** Each diagnosis is compared against the fault injected by the harness.

**Dead vs. hung nodes:** A refused connection indicates a dead process, while a read timeout after a connection is accepted indicates a potentially frozen process.

### Evaluation (Preliminary)

Claude was evaluated across six fault scenarios, with three runs per scenario.

| Scenario | Correct |
|---|---:|
| No fault | 3/3 |
| Follower crash | 2/3 |
| Leader crash | 3/3 |
| Quorum lost | 3/3 |
| Hung leader | 3/3 |
| Hung follower | 3/3 |
| **Overall** | **17/18 (94.4%)** |

**Misclassification:** In one follower-crash test, the agent classified the failure as a leader crash. The dead node's historical log showed that it had previously become leader, but did not establish its role immediately before the crash.

### Limitations

- Only 18 evaluations across one model; results are preliminary, not a reliable benchmark.
- Fault injection uses process termination and suspension, not actual network partitions.
- The Raft implementation does not currently include check-quorum behavior, so a leader may continue reporting its role after losing quorum.
- Historical logs can be misleading when leadership changes are not explicitly recorded.

### Running the Diagnoser (Windows)

Requires Go, Python, and an Anthropic API key.

```powershell
# Build the Raft node executable
go build -o bin\raftnode.exe .\cmd\node

# Install Python dependencies
pip install anthropic requests psutil

# Set your Anthropic API key
$env:ANTHROPIC_API_KEY = "your-api-key"

# Run three evaluations per scenario
python diagnoser\eval.py 3
```

## What I'd Do Differently

- **Membership changes** — currently cluster size is fixed at startup; real Raft supports adding/removing nodes dynamically
- **Log compaction (snapshots)** — log grows unbounded; production systems periodically snapshot state and truncate old log entries
- **gRPC transport** — would reduce serialization overhead and provide better type safety for inter-node RPCs
- **Read leases** — currently all reads go to leader; read leases would allow followers to serve reads safely
- **Check-quorum** — a leader should step down when it can't reach a majority, instead of reporting itself as leader
- **Availability zones** — spreading nodes across separate datacenters (not just racks) would survive a full datacenter outage
- **Infrastructure as code** — define the VMs, network, and firewall in Terraform or Bicep instead of CLI commands