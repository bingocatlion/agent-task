#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only

"""Admit the authenticated MongoDB history fixtures to the current coverage run."""

import argparse
import json
import math
from pathlib import Path


PREFIX = "execution-storage-go-coverage-mysql-mongodb-"
TEST_PREFIX = "TestMySQLMongo"
UNIT_TESTS = (
    TEST_PREFIX + "FrozenInsightIdentityExportFlags",
    TEST_PREFIX + "FrozenInsightIdentityExportApprovalBytes",
)
PASSED_ONCE = {"run": 1, "pass": 1}
SCENARIOS = {
    "history-mr": ("MRHistoryArchiveOffline", {"history_mode": "mr"}, "collectMRHistory"),
    "history-insight": ("InsightHistoryArchiveOffline", {"history_mode": "insight"}, "collectInsightHistory"),
    "issue-roster": ("IssueRosterArchiveOffline", {"history_mode": "issue-roster"}, "collectIssueRoster"),
    "issue-report-history": (
        "IssueReportHistoryArchiveOffline", {"history_mode": "issue-report-history"}, "collectIssueReportHistory"
    ),
    "reverse-mr-original-delivery": (
        "ReverseCandidateCLI", {"reverse_stage": "mr-original-delivery"}, "verifyMySQLMongoOriginalDelivery"
    ),
}
for case in ("legacy", "empty", "populated"):
    SCENARIOS[f"frozen-{case}"] = (
        "FrozenSourceReplayOffline",
        {"history_mode": "frozen-source", "frozen_case": case},
        "VerifyMySQLMongoFrozenSource",
    )
for case in ("empty", "populated"):
    test = "EmptyMRLineageArchiveOffline" if case == "empty" else "MRLineageArchiveOffline"
    SCENARIOS[f"mr-lineage-{case}"] = (
        test, {"history_mode": "mr-lineage", "archive_case": case}, "collectMRLineage"
    )
    SCENARIOS[f"mr-repository-anchors-{case}"] = (
        "MRRepositoryAnchorsOffline",
        {"history_mode": "mr-repository-anchors", "archive_case": case},
        "verifyMySQLMongoMRRepositoryAnchors",
    )
    SCENARIOS[f"insight-http-{case}"] = (
        "FrozenInsightCoverageHTTP",
        {"history_mode": "frozen-insight-http", "historical_http_case": case,
         "http_fixture_result": "route_assertions_passed"},
        "ExportMySQLMongoFrozenInsightIdentities",
    )
for case in ("empty", "populated", "older"):
    outcome = "older_archive_startup_refused" if case == "older" else "route_assertions_passed"
    SCENARIOS[f"mr-history-http-{case}"] = (
        "HistoricalMRReportHTTP",
        {"history_mode": "historical-mr-http", "historical_http_case": case, "http_fixture_result": outcome},
        "OpenHistoricalMRReports",
    )


def require_fields(document, fields, label):
    for key, value in fields.items():
        if document.get(key) != value:
            raise ValueError(f"{label} has unexpected {key}")


def require_profile(path, claimed):
    if not isinstance(claimed, dict) or not claimed:
        raise ValueError(f"{path.name} has no claimed covered source files")
    observed = {name: {"covered": 0, "statements": 0} for name in claimed}
    with path.open(encoding="utf-8") as profile:
        if profile.readline().strip() != "mode: set":
            raise ValueError(f"{path.name} must be in set mode")
        for line in profile:
            block, statements, hits = line.split()
            name = block.split(":", 1)[0]
            if name in observed:
                count = int(statements)
                observed[name]["statements"] += count
                if int(hits) > 0:
                    observed[name]["covered"] += count
    if observed != claimed or any(entry["covered"] <= 0 for entry in observed.values()):
        raise ValueError(f"{path.name} does not match the observed covered source files")


def verify_mode(directory, mode, sha, version, run):
    test, fields, function = SCENARIOS[mode]
    expected = [f"commit={sha}", f"mode={mode}", f"run_id={run}",
                f"go version {version} linux/amd64",
                f"candidate_build=agentflow/cmd/agentflow {version} {sha}"]
    for key in ("frozen_case", "archive_case", "historical_http_case"):
        if key in fields:
            expected.append(f"{key}={fields[key]}")
    if "historical_http_case" in fields:
        issue_dispatch = int(mode in ("mr-history-http-empty", "mr-history-http-populated"))
        expected.append(f"stage_native_issue_dispatch={issue_dispatch}")
    provenance = (directory / "provenance.txt").read_text(encoding="utf-8").splitlines()
    for line in expected:
        # Reject a duplicate or conflicting value for a provenance identity.
        identity = "go version " if line.startswith("go version ") else line.split("=", 1)[0] + "="
        if [found for found in provenance if found.startswith(identity)] != [line]:
            raise ValueError("candidate, scenario or run provenance does not match")
    status = (directory / "status.txt").read_text(encoding="utf-8")
    if status != "phase=complete\nfixture_exit=0\ncleanup_exit=0\n":
        raise ValueError("fixture or cleanup was incomplete")
    bootstrap = (directory / "status-bootstrap.txt").read_text(encoding="utf-8")
    if bootstrap != "".join(f"mongo_bootstrap_{step}=ready\n" for step in ("replica", "admin", "roles", "users")):
        raise ValueError("authenticated MongoDB bootstrap was incomplete")
    verdict = json.loads((directory / "test-summary.json").read_text(encoding="utf-8"))
    if verdict.get("verified") is not True:
        raise ValueError("fixture did not verify")
    require_fields(verdict, {
        **fields,
        "test": TEST_PREFIX + test,
        "go_test_exit": 0,
        "test_events": PASSED_ONCE,
        "package_events": {"pass": 1},
        "unexpected_test_count": 0,
        "failure_locations": [],
    }, "fixture receipt")
    functions = verdict.get("cli_functions")
    if (not isinstance(functions, dict) or function not in functions
            or any(type(hits) not in (int, float) or not math.isfinite(hits) or not 0 < hits <= 100
                   for hits in functions.values())):
        raise ValueError("native CLI missed a required function")
    require_profile(directory / "coverage.out", verdict.get("files"))
    require_profile(directory / "cli-coverage.out", verdict.get("cli_files"))
    if mode == "insight-http-empty":
        units = json.loads((directory / "unit-summary.json").read_text(encoding="utf-8"))
        if units != dict.fromkeys(UNIT_TESTS, PASSED_ONCE):
            raise ValueError("frozen Insight unit tests did not pass exactly once")
    return directory / "coverage.out", directory / "cli-coverage.out"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--sha", required=True)
    parser.add_argument("--version", required=True)
    parser.add_argument("--run", required=True)
    parser.add_argument("--mode", choices=SCENARIOS, help="validate a single fixture directory")
    args = parser.parse_args()
    profiles = []
    for mode in (args.mode,) if args.mode else SCENARIOS:
        directory = args.root if args.mode else args.root / (PREFIX + mode)
        try:
            profiles.extend(verify_mode(directory, mode, args.sha, args.version, args.run))
        except (OSError, ValueError, TypeError, AttributeError) as error:
            parser.exit(1, f"MongoDB history coverage {mode}: {error}\n")
    print("\n".join(str(profile) for profile in profiles))


if __name__ == "__main__":
    main()
