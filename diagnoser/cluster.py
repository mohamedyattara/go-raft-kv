import os, shutil, socket, subprocess, tempfile, time
import psutil
import requests

NODES = {"node-1": "127.0.0.1:8001", "node-2": "127.0.0.1:8002", "node-3": "127.0.0.1:8003"}
BINARY = os.environ.get("RAFT_BINARY", os.path.abspath(os.path.join("bin", "raftnode.exe")))

# ---- observation (module-level so the MCP server can use it too) ----
def node_status(nid, timeout=(3.5, 1.5)):   # (connect, read)
    """Query a node's /status. Distinguishes a dead process from a frozen one."""
    try:
        return requests.get(f"http://{NODES[nid]}/status", timeout=timeout).json()
    except requests.exceptions.ReadTimeout:
        return {"error": "timeout: connection accepted but no response"}
    except (requests.exceptions.ConnectTimeout, requests.exceptions.ConnectionError):
        return {"error": "connection refused"}


def read_log_tail(log_dir, nid, n=30):
    """Return the last n lines of a node's log file in log_dir."""
    path = os.path.join(log_dir, f"{nid}.log")
    try:
        with open(path) as f:
            return "".join(f.readlines()[-n:]) or "(empty log)"
    except FileNotFoundError:
        return f"(no log file for {nid})"
def _port_free(addr):
    """True if nothing is listening on this host:port anymore."""
    host, port = addr.split(":")
    with socket.socket() as s:
        try:
            s.bind((host, int(port)))
            return True
        except OSError:
            return False

class Cluster:
    def __init__(self):
        self.dir = tempfile.mkdtemp(prefix="raft-")
        self.procs, self.logfiles = {}, {}

    def start(self):
        if not os.path.exists(BINARY):
            subprocess.run(["go", "build", "-o", BINARY, "./cmd/node"], check=True)
        for nid, addr in NODES.items():
            peers = ",".join(a for n, a in NODES.items() if n != nid)
            path = os.path.join(self.dir, f"{nid}.log")
            f = open(path, "w")
            self.logfiles[nid] = (path, f)
            self.procs[nid] = subprocess.Popen(
                [BINARY, "--id", nid, "--address", addr, "--peers", peers],
                cwd=self.dir, stdout=f, stderr=subprocess.STDOUT,
            )

    # ---- observation ----
    def status(self, nid, timeout=(3.5, 1.5)):
        return node_status(nid, timeout)

    def wait_all_up(self, timeout=20):
        end = time.time() + timeout
        while time.time() < end:
            if all("error" not in self.status(n) for n in NODES):
                return
            time.sleep(0.5)
        dead = [n for n, p in self.procs.items() if p.poll() is not None]
        raise RuntimeError(f"not all nodes came up. exited: {dead}. "
                           f"status: { {n: self.status(n) for n in NODES} }")

    def tail_logs(self, nid, n=30):
        return read_log_tail(self.dir, nid, n)

    def find_leader(self):
        leaders = [n for n in NODES if self.status(n).get("role") == "leader"]
        return leaders[0] if len(leaders) == 1 else None

    def wait_for_leader(self, timeout=20):
        end = time.time() + timeout
        while time.time() < end:
            leader = self.find_leader()
            if leader:
                return leader
            time.sleep(0.5)
        raise RuntimeError("no stable leader elected")

    def _leader_term(self):
        sts = {n: self.status(n) for n in NODES}
        leaders = [(n, s["term"]) for n, s in sts.items() if s.get("role") == "leader"]
        terms = {s.get("term") for s in sts.values()}
        return leaders[0] if len(leaders) == 1 and len(terms) == 1 else None

    def wait_stable_leader(self, hold=3.0, timeout=30):
        end = time.time() + timeout
        while time.time() < end:
            first = self._leader_term()
            if first:
                time.sleep(hold)
                if self._leader_term() == first:   # same leader, same term, `hold` seconds later
                    return first[0]
            else:
                time.sleep(0.5)
        raise RuntimeError("leader never stabilized")

    def put(self, leader, key, val):
        try:
            requests.post(f"http://{NODES[leader]}/client-request",
                          json={"command": f"PUT {key} {val}"}, timeout=6)
        except requests.exceptions.RequestException:
            pass

    # ---- fault injection ----
    def kill(self, nid):
        self.procs[nid].kill()
        self.procs[nid].wait()

    def hang(self, nid):
        # Suspend freezes the process: the port stays open, nothing answers.
        psutil.Process(self.procs[nid].pid).suspend()

    def _wait_ports_free(self, timeout=10):
        end = time.time() + timeout
        while time.time() < end:
            if all(_port_free(a) for a in NODES.values()):
                return
            time.sleep(0.25)

    def _stop_procs(self):
        for p in self.procs.values():
            try:
                p.kill()
                p.wait()
            except Exception:
                pass
        for _, f in self.logfiles.values():
            f.close()
        self.procs, self.logfiles = {}, {}

    def start_clean(self, attempts=2):
        """Start the cluster, retrying once if a node fails to come up
        (e.g. a port still held by the previous run's process)."""
        for attempt in range(1, attempts + 1):
            self._wait_ports_free()
            self.start()
            try:
                self.wait_all_up()
                return
            except RuntimeError as e:
                self._stop_procs()
                if attempt == attempts:
                    raise
                print(f"  (cluster startup failed, retrying: {e})")
                shutil.rmtree(self.dir, ignore_errors=True)   # fresh folder: no leftover state/logs
                self.dir = tempfile.mkdtemp(prefix="raft-")
                time.sleep(2)

    def shutdown(self):
        self._stop_procs()
        shutil.rmtree(self.dir, ignore_errors=True)