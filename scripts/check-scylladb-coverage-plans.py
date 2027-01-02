"""Fail the coverage gate if the ScyllaDB jobs did not run the same complete plan."""

import json
from pathlib import Path
import re
import sys


def test_names(plan, field):
    names = plan[field]
    if (
        not isinstance(names, list)
        or not names
        or any(not isinstance(name, str) or not re.fullmatch(r"Test\w+", name) for name in names)
        or names != sorted(set(names))
    ):
        raise ValueError(f"{field} must contain sorted, unique Go test names")
    return set(names)


def read_plan(root, shard, package, topology="single"):
    directory = root / f"execution-storage-go-coverage-scylladb-{shard}"
    if topology == "rf3":
        directory /= "rf3"
    path = directory / "test-plan.json"
    plan = json.loads(path.read_text(encoding="utf-8"))
    if plan["shard"] != shard or plan["package"] != package:
        raise ValueError(f"wrong shard or package in {path.name} for {shard}")
    if plan.get("topology", "single") != topology:
        raise ValueError(f"{shard} reported the wrong {topology} topology")
    eligible = test_names(plan, "eligible_tests")
    selected = test_names(plan, "selected_tests")
    if not selected <= eligible:
        raise ValueError(f"{shard} selected tests outside its eligible list")
    return eligible, selected


def main(root):
    package = "agentflow/internal/runstore/scylladb"
    manifest = Path(__file__).resolve().parent.parent / "e2e/mantis/scylladb-coverage-rf3-tests.json"
    replica_tests = {shard: set(names) for shard, names in json.loads(manifest.read_text(encoding="utf-8")).items()}
    inventory = None
    accounted = set()
    for offset in range(5):
        shard = f"store-{offset}"
        eligible, selected = read_plan(root, shard, package)
        replica_plan = root / f"execution-storage-go-coverage-scylladb-{shard}" / "rf3" / "test-plan.json"
        replica_expected = replica_tests.get(shard)
        if replica_expected is not None:
            replica_eligible, replica_selected = read_plan(root, shard, package, "rf3")
            if replica_eligible != eligible:
                raise ValueError(f"{shard} topologies disagree about eligible tests")
            if replica_selected != replica_expected:
                raise ValueError(f"{shard} RF3 selection differs from the acceptance manifest")
            if selected & replica_selected:
                raise ValueError(f"{shard} topologies selected duplicate tests")
            selected.update(replica_selected)
        elif replica_plan.exists():
            raise ValueError(f"{shard} reported an unassigned RF3 test plan")
        if inventory is None:
            inventory = eligible
        if inventory != eligible:
            raise ValueError("ScyllaDB storage shards disagree about eligible tests")
        if accounted & selected:
            raise ValueError("ScyllaDB storage shards must partition all eligible tests exactly once")
        accounted.update(selected)
    if accounted != inventory:
        raise ValueError("ScyllaDB storage shards must partition all eligible tests exactly once")
    eligible_http, selected_http = read_plan(root, "http", "agentflow/internal/httpapi")
    if selected_http != eligible_http:
        raise ValueError("ScyllaDB HTTP shard must include every eligible test")
    print(f"Verified ScyllaDB coverage plans for {len(accounted)} storage and {len(eligible_http)} HTTP tests")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(f"Usage: {sys.argv[0]} coverage-artifact-directory")
    try:
        main(Path(sys.argv[1]))
    except (OSError, KeyError, TypeError, ValueError) as error:
        sys.exit(f"Invalid ScyllaDB coverage plan: {error}")
