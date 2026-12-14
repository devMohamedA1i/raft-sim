# dist-raft-sim

Deterministic in-memory Raft consensus simulator with elections, log replication, majority commit, applied state machines, and network partitions. Built with Python for distributed systems, queues, and resilience, it is designed to run locally and be exercised entirely offline in tests.

## Problem

Consensus bugs hide in timing and partitions. This simulator runs Raft over direct method calls with seeded election timeouts, so scenarios replay identically — including split-brain attempts during partitions.

## Quickstart

1. Install:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
```

2. Run an election and replicate commands:

```bash
dist-raft-sim --nodes 3 --commands "set x=1,set y=2" --json
```

3. Different seed, different timing:

```bash
dist-raft-sim --nodes 5 --seed 7
```

## Architecture

Nodes track term/voted_for/log/commit_index; elections use seeded randomized timeouts and log-freshness voting rules. Commits need majority replication in the leader term. `partition([[..],[..]])` cuts RPCs between groups; `heal()` restores them.

## Usage

```python
from dist_raft_sim import RaftCluster

cluster = RaftCluster(n=3, seed=42)
leader = cluster.run_until_leader()
cluster.propose("set x=1")
```

CLI flags: `--nodes`, `--seed`, `--commands LIST`, and `--json`.

## License

Apache-2.0. See [LICENSE](LICENSE).
