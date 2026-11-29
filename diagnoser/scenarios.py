import random
from cluster import NODES


def no_fault(c):
    return "no_fault"


def kill_follower(c):
    leader = c.find_leader()
    c.kill(random.choice([n for n in NODES if n != leader]))
    return "follower_crash"


def kill_leader(c):
    c.kill(c.find_leader())
    return "leader_crash"


def kill_two(c):
    for n in random.sample(list(NODES), 2):
        c.kill(n)
    return "quorum_lost"


def hang_leader(c):
    c.hang(c.find_leader())
    return "hung_node"


def hang_follower(c):
    leader = c.find_leader()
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