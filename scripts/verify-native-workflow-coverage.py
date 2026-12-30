# SPDX-License-Identifier: GPL-3.0-only
"""Check the exact candidate, workflow outcomes and profiles before aggregation."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import sys


MONGO_GIT_TESTS = {
    "TestMongoExecutionBinaryChecksOutPrivateGitThenApprovesHub",
    "TestMongoExecutionBinarySeparateWorkerChecksOutPrivateGit",
}
MONGO_TESTS = MONGO_GIT_TESTS | {
    "TestMongoExecutionBinaryAuditsThenRunsHubApproval",
    "TestMongoExecutionBinaryBrowserRejectsAndReworks",
    "TestMongoExecutionBinaryBrowserDispatchesIssue",
    "TestMongoExecutionBinaryWorkerReconcilesHistoricalIssueTask",
    "TestMongoExecutionBinaryBrowserClosesAndReopensIssue",
    "TestMongoExecutionBinaryBrowserDeletesSettledIssue",
}
MONGO_FILES = {
    "agentflow/internal/engine/fixed_git_checkout.go",
    "agentflow/internal/httpapi/fixed_execution_server.go",
    "agentflow/internal/httpapi/issue_fixed_dispatch.go",
    "agentflow/internal/httpapi/run_gate_rejection.go",
    "agentflow/internal/httpapi/runner_git_checkout.go",
    "agentflow/internal/runstore/mongodb/issue_dispatch.go",
    "agentflow/internal/runstore/mongodb/gate_rejection.go",
    "agentflow/internal/runstore/mongodb/git_https_hosts.go",
    "agentflow/internal/runner/daemon.go",
}
SCYLLA_CASES = {
    "script-chain": (
        "TestScyllaNativeChainThroughHTTPAndProductionRunner",
        {"agentflow/internal/runstore/scylladb/fixed_native_script.go", "agentflow/internal/scyllaworker/service.go"},
    ),
    "git-checkout-chain": (
        "TestScyllaExecutionBinaryContinuesProtectedGitHTTPSChain",
        {
            "agentflow/internal/httpapi/runner_git_checkout.go",
            "agentflow/internal/runner/verified_git_checkout.go",
            "agentflow/internal/runstore/scylladb/fixed_native_chain.go",
        },
    ),
    "agent-chain": (
        "TestScyllaNativeAgentChainThroughHTTPAndProductionRunner",
        {
            "agentflow/internal/httpapi/fixed_execution_native.go",
            "agentflow/internal/runstore/scylladb/fixed_native_agent.go",
            "agentflow/internal/runner/daemon.go",
        },
    ),
    "gate-rework": (
        "TestScyllaNativeGateReworkThroughHTTPAndProductionRunner",
        {"agentflow/internal/httpapi/fixed_execution_native.go", "agentflow/internal/runstore/scylladb/fixed_native_rework.go"},
    ),
    "cleanup-recovery": (
        "TestScyllaExecutionBinaryRunnerRecoversCleanupBeforeRelease",
        {
            "agentflow/internal/runstore/scylladb/fixed_native_cleanup.go",
            "agentflow/internal/runstore/scylladb/fixed_native_cleanup_coordinator.go",
        },
    ),
    "project-auto": (
        "TestScyllaExecutionBinaryProjectAutoMUIAndHubKeepOriginalDispatch",
        {
            "agentflow/internal/httpapi/fixed_execution_server.go",
            "agentflow/internal/runstore/scylladb/project_auto_queue.go",
            "agentflow/internal/runstore/scylladb/project_auto_runner_queue.go",
            "agentflow/internal/runner/daemon.go",
        },
    ),
    "hub-approval": (
        None,
        {
            "agentflow/internal/httpapi/fixed_execution_native.go",
            "agentflow/internal/runstore/scylladb/fixed_native_approval.go",
            "agentflow/internal/runstore/scylladb/fixed_native_cleanup.go",
            "agentflow/internal/runstore/scylladb/project_auto_queue.go",
            "agentflow/internal/runstore/scylladb/run_family_approval.go",
            "agentflow/internal/runstore/scylladb/run_family_cancel.go",
            "agentflow/internal/runstore/scylladb/run_family_cleanup.go",
            "agentflow/internal/runstore/scylladb/run_family_schedule.go",
            "agentflow/internal/runner/daemon.go",
        },
    ),
}
SCYLLA_HUB_DIRECT = "TestScyllaExecutionBinarySeparateAPIAndWorkerApproveOriginalHubTask"
SCYLLA_HUB_NESTED = "TestScyllaExecutionBinaryNestedLOOPKeepsWorkspaceAndHubReceipt"
SCYLLA_HUB_NESTED_CANCEL = "TestScyllaExecutionBinaryNestedLOOPCancelsOriginalHubTask"
SCYLLA_HUB_NESTED_FAILURE = "TestScyllaExecutionBinaryNestedLOOPFailsOriginalHubTask"
SCYLLA_HUB_NESTED_AUTO = "TestScyllaExecutionBinaryNestedLOOPAutomaticallyPlacesOriginalHubTask"
SCYLLA_HUB_CHAINS = {
    "TestScyllaExecutionBinaryChainTerminalGateOriginalHubTask",
    "TestScyllaExecutionBinaryChainIntermediateGateOriginalHubTask",
    "TestScyllaExecutionBinaryChainMultipleGatesOriginalHubTask",
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def verify_profile(root, source, version, programs, files, status):
    provenance = (root / "provenance.txt").read_text(encoding="utf-8").splitlines()
    require(provenance and provenance[0] == source, f"{root.name}: source commit mismatch")
    required_builds = {f"candidate_build={program} go{version} {source}" for program in programs}
    require(required_builds <= set(provenance) and f"go version go{version} linux/amd64" in provenance,
            f"{root.name}: build provenance mismatch")
    require((root / "status.txt").read_text(encoding="utf-8") == status, f"{root.name}: fixture lifecycle failed")
    profile = (root / "coverage.out").read_bytes()
    digest = (root / "coverage.sha256").read_text(encoding="utf-8").strip()
    require(sha256(profile).hexdigest() == digest, f"{root.name}: profile digest mismatch")
    lines = iter(profile.decode("utf-8").splitlines())
    require(next(lines, None) == "mode: set", f"{root.name}: expected set coverage mode")
    covered = set()
    for line in lines:
        location, statements, hits = line.split()
        if int(statements) > 0 and int(hits) > 0:
            covered.add(location.rsplit(":", 1)[0])
    require(files <= covered, f"{root.name}: required coverage missing: {sorted(files - covered)}")


def verify_mongo(root, source, version):
    verify_profile(root, source, version, ("execution", "runner", "hub"), MONGO_FILES, "fixture_exit=0\ncleanup_exit=0\n")
    provenance = (root / "provenance.txt").read_text(encoding="utf-8").splitlines()
    resources = (root / "fixture-resources.txt").read_text(encoding="utf-8").splitlines()
    summary = json.loads((root / "test-summary.json").read_text(encoding="utf-8"))
    tests, native = summary["fixed_http"], summary["native_processes"]
    require("suite=http-native-browser" in provenance and "mongod_wait_exit=0" in resources
            and summary["suite"] == "http-native-browser" and tests["passed"] is True
            and tests["go_test_exit"] == 0 and tests["package_result"] == "pass"
            and tests["test_results"] == dict.fromkeys(MONGO_TESTS, "pass")
            and tests["test_runs"] == dict.fromkeys(MONGO_TESTS, 1)
            and tests["unexpected_tests"] == [] and tests["files_without_hits"] == []
            and all("authenticated_git_pack" in tests["fixture_diagnostics"].get(name, []) for name in MONGO_GIT_TESTS)
            and native["builds_with_counters"] >= 2 and native["counter_files"] >= 4,
            "MongoDB browser cases, cleanup or process counters are incomplete")


def verify_scylla(root, source, version, scenario_names=None):
    for scenario in scenario_names or SCYLLA_CASES:
        test, files = SCYLLA_CASES[scenario]
        report = root / scenario
        programs = ("agentflow/cmd/agentflow", "agentflow/cmd/agentflow-runner")
        if scenario in {"hub-approval", "project-auto"}:
            programs += ("mantis.local/mantis/cmd/mantis-hub",)
        verify_profile(report, source, version, programs, files,
                       "phase=complete\nfixture_exit=0\ncleanup_exit=0\n")
        summary = json.loads((report / "test-summary.json").read_text(encoding="utf-8"))
        native = json.loads((report / "coverage-summary.json").read_text(encoding="utf-8"))
        minimum_counter_files = {"agent-chain": 2, "git-checkout-chain": 3}.get(scenario, 4)
        require(summary["scenario"] == scenario and summary["passed"] is True and summary["go_test_exit"] == 0
                and summary["package_events"] == {"pass": 1} and summary["unexpected_test_count"] == 0
                and native["scenario"] == scenario and native["native_commands"] == ["agentflow", "agentflow-runner"]
                and native["builds_with_counters"] >= 2 and native["counter_files"] >= minimum_counter_files,
                f"ScyllaDB {scenario}: expected test and process counters are incomplete")
        if scenario == "hub-approval":
            active_cancel = SCYLLA_HUB_DIRECT + "/active_cancellation"
            hub_cases = {SCYLLA_HUB_DIRECT, SCYLLA_HUB_DIRECT + "/issue_closure", active_cancel, SCYLLA_HUB_NESTED, SCYLLA_HUB_NESTED_CANCEL, SCYLLA_HUB_NESTED_AUTO, SCYLLA_HUB_NESTED_FAILURE} | SCYLLA_HUB_CHAINS
            hub_cases.update(f"{name}/{action}" for name in SCYLLA_HUB_CHAINS for action in ("approve", "reject", "cancel"))
            approved = {SCYLLA_HUB_DIRECT, SCYLLA_HUB_NESTED, SCYLLA_HUB_NESTED_AUTO} | {name + "/approve" for name in SCYLLA_HUB_CHAINS}
            require(summary["hub_cases"] == dict.fromkeys(hub_cases, {"run": 1, "pass": 1})
                    and summary["hub_approval_receipts"] == dict.fromkeys(approved, 1)
                    and summary["hub_active_cancellation_receipts"] == {active_cancel: 1, SCYLLA_HUB_NESTED_CANCEL: 1}
                    and summary["hub_automatic_placement_receipts"] == {SCYLLA_HUB_NESTED_AUTO: 1}
                    and summary["hub_first_script_failure_receipts"] == {SCYLLA_HUB_NESTED_FAILURE: 1},
                    "ScyllaDB Hub approval cases or original task receipts are incomplete")
        else:
            require(summary["test"] == test and summary["test_events"] == {"run": 1, "pass": 1},
                    f"ScyllaDB {scenario}: expected exactly one passing scenario")
        if scenario == "project-auto":
            require(summary["project_auto_receipts"] == 1, "ScyllaDB project auto: missing original Hub and Run receipts")
        if scenario == "git-checkout-chain":
            continuations = summary["git_continuations"]
            require(summary["authenticated_checkouts"] == 1 and len(continuations) == 1,
                    "ScyllaDB Git chain: missing exact checkout or continuation receipt")
            receipt = continuations[0]
            require(receipt["worker_generation_after"] > receipt["worker_generation_before"] >= 1
                    and receipt["authenticated_uploads_before"] == receipt["authenticated_uploads_after"] > 0,
                    "ScyllaDB Git chain: Worker continuity or original Git checkout was lost")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    verifiers = {"mongodb": verify_mongo, "scylladb": verify_scylla}
    parser.add_argument("backend", choices=verifiers)
    parser.add_argument("evidence", type=Path)
    parser.add_argument("source")
    parser.add_argument("go_version")
    parser.add_argument("--scylla-scenario", choices=SCYLLA_CASES)
    args = parser.parse_args()
    if args.scylla_scenario and args.backend != "scylladb":
        parser.error("--scylla-scenario requires the scylladb backend")
    try:
        if args.scylla_scenario:
            verify_scylla(args.evidence, args.source, args.go_version, (args.scylla_scenario,))
        else:
            verifiers[args.backend](args.evidence, args.source, args.go_version)
    except (KeyError, OSError, TypeError, ValueError) as error:
        sys.exit(f"{args.backend} native workflow coverage rejected: {error}")


if __name__ == "__main__":
    main()
