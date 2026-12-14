from dist_raft_sim import RaftCluster
from dist_raft_sim.cli import main


def test_election_and_replication():
    cluster = RaftCluster(n=3, seed=42)
    leader = cluster.run_until_leader()
    assert leader is not None
    assert cluster.propose("set x=1")
    assert leader.applied == ["set x=1"]
    cluster.step()
    followers = [n for n in cluster.nodes.values() if n.id != leader.id]
    assert all(f.applied == ["set x=1"] for f in followers)


def test_partition_prevents_commit():
    cluster = RaftCluster(n=3, seed=7)
    leader = cluster.run_until_leader()
    others = [n.id for n in cluster.nodes.values() if n.id != leader.id]
    cluster.partition([[leader.id], others])
    cluster.propose("isolated-write")
    assert leader.applied == []
    cluster.heal()
    for _ in range(6):
        cluster.step()
    assert "isolated-write" in leader.applied


def test_cli(capsys):
    assert main(["--nodes", "3", "--json"]) == 0
    assert '"leader"' in capsys.readouterr().out
