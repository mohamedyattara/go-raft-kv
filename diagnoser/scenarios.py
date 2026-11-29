import random
from cluster import NODES


def _leader(c):
    leader = c.find_leader()
    if leader is None:
        raise RuntimeError("no single leader at injection time")
    return leader


def no_fault(c):
    return "no_fault"


def kill_follower(c):
    leader = _leader(c)
    c.kill(random.choice([n for n in NODES if n != leader]))
    return "follower_crash"


def kill_leader(c):
    c.kill(_leader(c))
    return "leader_crash"


def kill_two(c):
    for n in random.sample(list(NODES), 2):
        c.kill(n)
    return "quorum_lost"


def hang_leader(c):
    c.hang(_leader(c))
    return "hung_node"


def hang_follower(c):
    leader = _leader(c)
    c.hang(random.choice([n for n in NODES if n != leader]))
    return "hung_node"


SCENARIOS = {
    "no_fault": no_fault,
    "kill_follower": kill_follower,
    "kill_leader": kill_leader,
    "kill_two": kill_two,
    "hang_leader": hang_leader,
    "hang_follower": hang_follower,
}