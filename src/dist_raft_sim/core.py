"""Deterministic in-memory Raft consensus simulator."""

from __future__ import annotations

import random
from dataclasses import dataclass, field


@dataclass
class Node:
    id: str
    role: str = "follower"
    term: int = 0
    voted_for: str | None = None
    log: list = field(default_factory=list)
    commit_index: int = -1
    last_applied: int = -1
    applied: list = field(default_factory=list)
    election_deadline: int = 0
    heartbeat_deadline: int = 0
    votes: set = field(default_factory=set)

    def last_log_term(self):
        return self.log[-1][0] if self.log else 0

    def last_log_index(self):
        return len(self.log) - 1


class RaftCluster:
    def __init__(self, n=3, seed=42):
        if n < 1:
            raise ValueError("cluster needs at least one node")
        self.rng = random.Random(seed)
        self.nodes = {}
        self.now = 0
        self.partition_groups = None
        self.pending = []
        for i in range(n):
            node = Node(id=f"n{i + 1}")
            node.election_deadline = self._timeout()
            self.nodes[node.id] = node

    def _timeout(self):
        return self.now + self.rng.randint(10, 20)

    def can_talk(self, a, b):
        if self.partition_groups is None:
            return True
        group_of = {}
        for idx, group in enumerate(self.partition_groups):
            for member in group:
                group_of[member] = idx
        return group_of.get(a) == group_of.get(b)

    def partition(self, groups):
        self.partition_groups = [list(g) for g in groups]

    def heal(self):
        self.partition_groups = None

    def leader(self):
        for node in self.nodes.values():
            if node.role == "leader":
                return node
        return None

    def request_vote(self, candidate, voter):
        if not self.can_talk(candidate.id, voter.id):
            return False
        if candidate.term < voter.term:
            return False
        fresh = (candidate.last_log_term(), candidate.last_log_index()) >= (
            voter.last_log_term(),
            voter.last_log_index(),
        )
        if fresh and voter.voted_for in (None, candidate.id):
            voter.voted_for = candidate.id
            voter.term = candidate.term
            voter.election_deadline = self._timeout()
            return True
        if candidate.term > voter.term:
            voter.term = candidate.term
            voter.voted_for = None
        return False

    def append_entries(self, leader, follower, prev_index, prev_term, entries):
        if not self.can_talk(leader.id, follower.id):
            return False
        if leader.term < follower.term:
            return False
        follower.term = leader.term
        follower.role = "follower"
        follower.election_deadline = self._timeout()
        if prev_index >= 0 and (
            prev_index >= len(follower.log) or follower.log[prev_index][0] != prev_term
        ):
            return False
        for offset, entry in enumerate(entries):
            index = prev_index + 1 + offset
            if index < len(follower.log):
                if follower.log[index] != entry:
                    follower.log = follower.log[:index] + [entry]
            else:
                follower.log.append(entry)
        return True

    def _replicate(self, leader):
        acked = {leader.id}
        for node in self.nodes.values():
            if node.id == leader.id or not self.can_talk(leader.id, node.id):
                continue
            match = node.last_log_index()
            while match >= -1:
                prev_term = leader.log[match][0] if match >= 0 else 0
                ok = self.append_entries(leader, node, match, prev_term, leader.log[match + 1 :])
                if ok:
                    acked.add(node.id)
                    break
                match -= 1
        majority = len(self.nodes) // 2 + 1
        for index in range(leader.last_log_index(), leader.commit_index, -1):
            count = sum(1 for nid in acked if self.nodes[nid].last_log_index() >= index)
            if count >= majority and leader.log[index][0] == leader.term:
                leader.commit_index = index
                break
        for nid in acked:
            node = self.nodes[nid]
            node.commit_index = leader.commit_index
            while node.last_applied < node.commit_index and node.last_applied + 1 < len(node.log):
                node.last_applied += 1
                node.applied.append(node.log[node.last_applied][1])

    def propose(self, command):
        leader = self.leader()
        if leader is None:
            self.pending.append(command)
            return False
        leader.log.append((leader.term, command))
        self._replicate(leader)
        return True

    def step(self):
        self.now += 1
        # election timeouts
        for node in list(self.nodes.values()):
            if node.role == "leader":
                if self.now >= node.heartbeat_deadline:
                    node.heartbeat_deadline = self.now + 3
                    self._replicate(node)
                continue
            if self.now >= node.election_deadline:
                node.role = "candidate"
                node.term += 1
                node.voted_for = node.id
                node.votes = {node.id}
                node.election_deadline = self._timeout()
                for other in self.nodes.values():
                    if other.id == node.id:
                        continue
                    if other.term > node.term:
                        node.term = other.term
                        node.role = "follower"
                        break
                    if self.request_vote(node, other):
                        node.votes.add(other.id)
                if len(node.votes) >= len(self.nodes) // 2 + 1:
                    node.role = "leader"
                    node.heartbeat_deadline = self.now + 3
                    node.log = list(node.log)
                    self._replicate(node)
                    queued, self.pending = self.pending, []
                    for command in queued:
                        self.propose(command)
        return self.leader()

    def run_until_leader(self, max_steps=200):
        for _ in range(max_steps):
            if self.leader() is not None:
                return self.leader()
            self.step()
        return self.leader()

    def state(self):
        return {
            nid: {
                "role": n.role,
                "term": n.term,
                "log": list(n.log),
                "commit_index": n.commit_index,
                "applied": list(n.applied),
            }
            for nid, n in sorted(self.nodes.items())
        }
