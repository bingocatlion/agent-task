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


def read_plan(root, shard, package):
    path = root / f"execution-storage-go-coverage-scylladb-{shard}" / "test-plan.json"
    plan = json.loads(path.read_text(encoding="utf-8"))
    if plan["shard"] != shard or plan["package"] != package:
        raise ValueError(f"wrong shard or package in {path.name} for {shard}")
    eligible = test_names(plan, "eligible_tests")
    selected = test_names(plan, "selected_tests")
    if not selected <= eligible:
        raise ValueError(f"{shard} selected tests outside its eligible list")
    return eligible, selected


def main(root):
    package = "agentflow/internal/runstore/scylladb"
    inventory = None
    accounted = set()
    for offset in range(3):
        eligible, selected = read_plan(root, f"store-{offset}", package)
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
