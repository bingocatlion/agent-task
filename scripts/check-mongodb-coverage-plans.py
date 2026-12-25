"""Check that the MongoDB coverage profiles tested one complete storage plan."""

import json
from pathlib import Path
import re
import sys


def names(plan, field):
    tests = plan[field]
    if (
        not isinstance(tests, list)
        or not tests
        or any(not isinstance(test, str) or not re.fullmatch(r"Test[A-Za-z0-9_]+", test) for test in tests)
        or tests != sorted(set(tests))
    ):
        raise ValueError(f"{field} must contain sorted, unique top-level Go test names")
    return set(tests)


def verify(root):
    package = "agentflow/internal/runstore/mongodb"
    inventory = None
    accounted = set()
    for offset in range(3):
        shard = f"runstore-{offset}"
        artifact = root / f"execution-storage-go-coverage-mongodb-{shard}"
        plan = json.loads((artifact / "test-plan.json").read_text(encoding="utf-8"))
        summary = json.loads((artifact / "test-summary.json").read_text(encoding="utf-8"))
        if plan["shard"] != shard or plan["package"] != package:
            raise ValueError(f"wrong shard or package in {shard} test plan")
        if (
            summary["suite"] != "runstore" or summary["shard"] != shard
            or summary["package"] != package or summary["passed"] is not True
        ):
            raise ValueError(f"invalid test verdict for {shard}")
        eligible, selected = names(plan, "eligible_tests"), names(plan, "selected_tests")
        if inventory is None:
            inventory = eligible
        if eligible != inventory or not selected <= inventory or accounted & selected:
            raise ValueError(f"{shard} overlaps another shard or disagrees on the test inventory")
        passed = {test for test in summary["passed_tests"] if "/" not in test}
        skipped = set(summary["declared_topology_skips"])
        if passed & skipped or (passed | skipped) != selected:
            raise ValueError(f"{shard} test verdict does not reconcile its selected top-level tests")
        accounted.update(selected)
    if accounted != inventory:
        raise ValueError("MongoDB storage shards must partition all eligible tests exactly once")
    print(f"Verified full MongoDB coverage plan of {len(accounted)} storage tests across three shards")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(f"Usage: {sys.argv[0]} coverage-artifact-directory")
    try:
        verify(Path(sys.argv[1]))
    except (OSError, KeyError, TypeError, ValueError) as error:
        sys.exit(f"Invalid MongoDB coverage plan: {error}")
