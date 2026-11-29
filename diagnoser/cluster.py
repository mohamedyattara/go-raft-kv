import os, shutil, subprocess, tempfile, time
import psutil
import requests

NODES = {"node-1": "localhost:8001", "node-2": "localhost:8002", "node-3": "localhost:8003"}
BINARY = os.environ.get("RAFT_BINARY", os.path.abspath(os.path.join("bin", "raftnode.exe")))


class Cluster:
    def __init__(self):
        self.dir = tempfile.mkdtemp(prefix="raft-")
        self.procs, self.logfiles = {}, {}

    def start(self):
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
    def status(self, nid, timeout=1.5):
        try:
            return requests.get(f"http://{NODES[nid]}/status", timeout=timeout).json()
        except requests.exceptions.Timeout:
            return {"error": "timeout: connection accepted but no response"}
        except requests.exceptions.ConnectionError:
            return {"error": "connection refused"}

    def tail_logs(self, nid, n=30):
        with open(self.logfiles[nid][0]) as f:
            return "".join(f.readlines()[-n:]) or "(empty log)"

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

    def shutdown(self):
        for p in self.procs.values():
            try:
                p.kill()
                p.wait()
            except Exception:
                pass
        for _, f in self.logfiles.values():
            f.close()
        shutil.rmtree(self.dir, ignore_errors=True)