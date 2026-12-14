"""CLI for dist-raft-sim."""

from __future__ import annotations

import argparse
import json

from . import __version__
from .core import RaftCluster


def build_parser():
    p = argparse.ArgumentParser(
        prog="dist-raft-sim", description="Simulate a Raft cluster election and log replication."
    )
    p.add_argument("--nodes", type=int, default=3)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument(
        "--commands",
        default="set x=1,set y=2",
        help="comma-separated commands to propose after election",
    )
    p.add_argument("--json", action="store_true")
    p.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    cluster = RaftCluster(n=args.nodes, seed=args.seed)
    leader = cluster.run_until_leader()
    for command in [c.strip() for c in args.commands.split(",") if c.strip()]:
        cluster.propose(command)
    cluster.step()
    state = cluster.state()
    if args.json:
        print(json.dumps({"leader": leader.id if leader else None, "state": state}, indent=2))
    else:
        print(f"leader={leader.id if leader else None}")
        for nid, info in state.items():
            print(f"{nid}: role={info['role']} term={info['term']} applied={info['applied']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
