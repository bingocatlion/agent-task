#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Collect the combined return proof without publishing fixture logs."""

from argparse import ArgumentParser
import json
from pathlib import Path
import re


TEST = "TestMySQLScyllaIssueDispatchReportHistory"
COMMON = {
    "native_family": "RECOMMISSION_CUTOVER_RUN_FAMILY_RUNTIME verified v46 install",
    "native_deletion": "RECOMMISSION_CUTOVER_NATIVE_DELETION verified v46 admission",
    "source_fence": "RECOMMISSION_CUTOVER_FAMILY_SOURCE_FENCE verified permanent source seal",
    "combined_authority": "RECOMMISSION_CUTOVER_EXECUTION_MYSQL_AUTHORITY verified combined project, account and workflow data on isolated MySQL",
    "ordinary_runner_history": "RECOMMISSION_CUTOVER_ORDINARY_MYSQL_RUNNER_HISTORY verified original Runner tasks, sparse events and Shell logs",
    "family_readback": "RECOMMISSION_CUTOVER_FAMILY_MYSQL_REPOSITORY verified ordinary dispatch replay, child lineage, approvals, Runner history and artifacts",
    "retained_history": "RECOMMISSION_CUTOVER_EXECUTION_RETAINED_HISTORY verified frozen MySQL predecessor, merged rows, drift refusal and exact replay",
}
TERMINAL = {
    "rollback": {
        "protected_rollback": "RECOMMISSION_CUTOVER_EXECUTION_PROTECTED_ROLLBACK verified original MySQL rows remain after removing newly materialized rows",
        "archive_abort": "RECOMMISSION_CUTOVER_FAMILY_MYSQL_STAGE verified private ScyllaDB archive import, independent MySQL audit and abort",
    },
    "live-processes": {
        "runtime_authority": "RECOMMISSION_CUTOVER_EXECUTION_RUNTIME_AUTHORITY verified actual source, TLS grants, protected history and independent SQL decision",
        "runtime_processes": "RECOMMISSION_CUTOVER_EXECUTION_RUNTIME_PROCESSES verified real API and Worker restart, original family, native Runner, approvals and new writes",
    },
}
PROGRESS = {
    "report_runner_settlement": "SCYLLA_REPORT_RUNNER_SETTLEMENT verified real Runner output",
    "reverse_authorization": "SCYLLA_REPORT_HANDOFF_AUTHORIZATION verified one terminal decision",
    "source_restart": "SCYLLA_REPORT_RETURN_RUNTIME verified original report Run",
    "directory_v30": "RECOMMISSION_CUTOVER_REPORT_DIRECTORY verified v30 offline install",
    "report_v33": "RECOMMISSION_CUTOVER_REPORT_SCOPE verified v33 backfill",
    "insight_v38": "RECOMMISSION_CUTOVER_INSIGHT verified v38 scoped source issuance",
    "family_v42": "RECOMMISSION_CUTOVER_RUN_FAMILY_PLAN verified exact v42 history",
    "native_report": "RECOMMISSION_CUTOVER_NATIVE_REPORT verified v42 MR catalogs",
    "family_v46": COMMON["native_family"],
    "return_plan": "RECOMMISSION_CUTOVER_FAMILY_RETURN_PLAN verified read-only v46 snapshot",
    "return_archive": "RECOMMISSION_CUTOVER_FAMILY_RETURN_ARCHIVE verified private native archive",
    "retained_rows": COMMON["retained_history"],
}
FIXTURE_LOCATIONS = re.compile(r"^\s*(execution_[a-z_]+_test\.go:[1-9][0-9]*):", re.M)
OBSERVER_PHASES = re.compile(
    r"^[ \t]*execution_[a-z_]+_test\.go:[1-9][0-9]*: SCYLLA_CUTOVER_OBSERVER phase="
    r"(initial|cutover-(?:report|scope|insight|native-report|run-family)-(?:install|verify|reopen)|"
    r"cutover-run-family-(?:freeze|return-seal|return-verify)) state=(connecting|connected)[ \t]*$",
    re.M,
)
FAILURE_CATEGORIES = re.compile(
    r"(?:MySQL predecessor and projection disagree on [a-z_]+\.[a-z_]+|"
    r"MySQL target does not match the retained predecessor and materialized execution history|"
    r"could not restore predecessor fixture relation [a-z_]+ \(MySQL error \d{1,5}(?=\W)|"
    r"SQL067_FAILURE (?:historical-parent|historical-child|runner-bind|runner-list|runner-share|"
    r"new-dispatch|run-await-review|run-approve|run-await-cleanup|dispatch-replay) "
    r"(?:transport|status-[1-5][0-9]{2}-expected-[1-5][0-9]{2}|mysql-[0-9]{1,5}|decode|identity-or-state|lineage|approval|missing-code)\b|"
    r"SQL067_FAILURE run-approve conflict-(?:checkpoint-busy|stale-decision|cancel-pending|lease-held|lease-lost|non-workflow-run|unclassified)\b|"
    r"combined SQL 067 authority [a-z-]+ (?:refused|failed)|"
    r"combined SQL 067 (?:api|worker) startup exited: (?:process-context-ended|runtime-session|runtime-authority|"
    r"unexpected-source-account|unexpected-source-credentials|source-fence|predecessor-connection|access-denied|"
    r"permission-denied|missing-file|uncategorized)|"
    r"panic: test timed out after [0-9]+m(?:[0-9]+s)?|"
    r"cutover fixture timed out waiting for combined SQL 067 (?:api|worker) listener|"
    r"cutover fixture timed out waiting for combined SQL 067 (?:Runner online|real Runner output|approved Run and cleanup)|"
    r"combined SQL 067 did not prove role refusal before API startup|"
    r"disposable Scylla maintenance transition cutover-[a-z-]+ failed|"
    r"cutover observer failed phase=(?:initial|cutover-[a-z-]+) reason=(?:connection|context-ended)|"
    r"MySQL reverse candidate operation failed \(error [0-9]{1,5}\)|"
    r"cutover fixture process exited: (?:exit status [0-9]{1,3}|signal: (?:killed|terminated))|"
    r"combined SQL 067 Run reached [a-z_]+ before review|"
    r"combined SQL 067 restart changed a historical Run revision)"
)


def read_log(directory, name):
    path = directory / name
    return path.read_text(encoding="utf-8", errors="replace") if path.is_file() else ""


def verdict(proof, status, fixture):
    test_log = read_log(fixture, "test.log")
    cleanup_lines = set(read_log(fixture, "cleanup.log").splitlines())
    required_cleanup = {
        "test_exit=0 harness_exit=0 cleanup_exit=0",
        "scylla_cleanup=0",
        "owned_mysql_containers_remaining=0",
        "owned_mysql_networks_remaining=0",
    }
    removed_count = sum(re.fullmatch(r"removed_mysql_container=[0-9a-f]{64}", line) is not None for line in cleanup_lines)
    markers = COMMON | TERMINAL[proof]
    checks = {name: marker in test_log for name, marker in markers.items()}
    other_markers = (marker for case, case_markers in TERMINAL.items() if case != proof for marker in case_markers.values())
    other_terminal = any(marker in test_log for marker in other_markers)
    test_passes = len(re.findall(r"^--- PASS: " + TEST + r" \(", test_log, re.M))
    skipped = len(re.findall(r"^\s*--- SKIP:", test_log, re.M))
    failed = len(re.findall(r"^\s*--- FAIL:", test_log, re.M))
    cleaned = required_cleanup <= cleanup_lines and removed_count == 3
    passed = status == 0 and test_passes == 1 and not skipped and not failed and cleaned and not other_terminal and all(checks.values())
    return {
        "test": TEST, "proof": proof, "fixture_exit": status, "test_passes": test_passes,
        "skipped": skipped, "failed": failed, "checks": checks, "unexpected_terminal": other_terminal,
        "cleaned_up": cleaned, "removed_mysql_containers": removed_count,
        "cleanup_receipts": sorted(required_cleanup & cleanup_lines),
        "runtime_phases": re.findall(r"\bSQL067_PHASE (wrong-role-refused|(?:api|worker)-(?:start|listening)|"
                                     r"historical-parent-readable|historical-family-readable|runner-code-issued|"
                                     r"runner-enrolled|dispatch-created|approval-committed|checkpoint-and-cleanup-verified)\b", test_log),
        "fixture_progress": [name for name, marker in PROGRESS.items() if marker in test_log],
        "observer_phases": [{"phase": phase, "state": state} for phase, state in OBSERVER_PHASES.findall(test_log)],
        "fixture_locations": [] if passed else list(dict.fromkeys(FIXTURE_LOCATIONS.findall(test_log))),
        "failure_categories": [] if passed else sorted(set(FAILURE_CATEGORIES.findall(test_log))),
        "passed": passed,
    }


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("proof", choices=TERMINAL)
    parser.add_argument("fixture_status", type=int)
    parser.add_argument("fixture", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    result = verdict(args.proof, args.fixture_status, args.fixture)
    args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
