# SPDX-License-Identifier: GPL-3.0-only
"""Verify notification relay test events and combine their statement counters."""

import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import re


RUNNER = "agentflow/internal/runner"
HTTP = "agentflow/internal/httpapi"
REPO = "agentflow/internal/repo"
NOTIFICATION = "agentflow/internal/notification"
RELATIONAL_RELAY = "TestHubNotificationRelay_RecoversFromReceiptLoss_AcrossRealHTTPServices"

SUITES = {
    "relational": {
        "runner": ("atomic", {RUNNER: {
            "TestMantisHubDispatchSendsReviewNotice",
            "TestMantisPostgresDispatchSendsReviewNotice",
        }}),
        "relay": ("atomic", {
            HTTP: {RELATIONAL_RELAY} | {
                f"{RELATIONAL_RELAY}/{fixture}"
                for fixture in ("SQLite", "PostgreSQL", "PostgreSQLHubMySQLPlatform")
            },
            NOTIFICATION: {
                "TestHubEventNotice_ReplaysOneDelivery_WhenReceiptIsLost",
                "TestHubReceiptMatchesOnlyTheOriginalSendGeneration",
            },
        }),
        "mysql": ("atomic", {REPO: {
            "TestMySQL" + suffix for suffix in (
                "HubNoticeReplayReadsCommittedReceiptWhileBotConfigIsLocked",
                "NotificationRetryReceiptSerializes",
                "BotRetentionPurge",
                "PushTrialReservation",
                "PushTrialSettlement",
                "WeComTrialReceipt",
                "NotificationTargetReceipt",
                "StopBotPreservesOriginalTrialReceipts",
            )
        }}),
    },
    "mongodb": {"relay": ("atomic", {HTTP: {"TestHubNotificationRelay_MongoDBAfterFailover"}})},
    "scylladb": {"relay": ("set", {HTTP: {"TestHubNotificationRelay_ScyllaDBTeam"}})},
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def verify_events(events, expected):
    observed = Counter()
    for event in events:
        package, test, action = event["Package"], event["Test"], event["Action"]
        require(package in expected, f"unexpected package {package}")
        require(action not in {"fail", "skip"}, f"{package}/{test}: {action}")
        observed[package, test, action] += 1
    for package, cases in expected.items():
        require(observed[package, None, "pass"] == 1, f"{package}: missing package pass")
        for name in cases:
            require(all(observed[package, name, action] == 1 for action in ("run", "pass")),
                    f"{package}/{name}: missing or repeated run/pass")


def merge_profile(profile, mode, packages, blocks):
    lines = iter(profile.decode().splitlines())
    require(next(lines, None) == f"mode: {mode}", f"expected {mode} coverage profile")
    covered_packages = set()
    for line in lines:
        position, size, count = line.split()
        statements, hits = int(size), int(count)
        require(statements >= 0 and hits >= 0, f"invalid coverage block {position}")
        previous_size, hit = blocks.get(position, (statements, False))
        require(statements == previous_size, f"conflicting statement counts at {position}")
        blocks[position] = statements, hit or hits > 0
        if hits > 0 and statements > 0:
            covered_packages.add(position.rsplit("/", 1)[0])
    require(packages <= covered_packages, f"coverage missing for {sorted(packages - covered_packages)}")


def verify(root, backend, commit, run_id, prepare):
    provenance = (root / "provenance.txt").read_text().splitlines()
    require(provenance[:2] == [f"commit={commit}", f"run_id={run_id}"], "candidate or workflow run mismatch")
    require(len(provenance) == 3 and re.fullmatch(r"go version go[0-9.]+ linux/amd64", provenance[2]),
            "missing Go build provenance")
    for category in ("fixtures", "userns"):
        before = (root / f"{category}-before.txt").read_bytes()
        after = (root / f"{category}-after.txt").read_bytes()
        require(before and before == after, f"{category} differ before and after acceptance")
    if backend == "relational":
        for suite in ("runner", "relay"):
            require(re.fullmatch(r"16\.[0-9]+[^\n|]*\|TLSv1\.[23]\n",
                                 (root / f"{suite}-tls.txt").read_text()), f"{suite}: missing PostgreSQL TLS exchange")
    if backend == "mongodb":
        require((root / "mongodb-election.txt").read_text() == "mongodb_primary_reelected\n",
                "missing MongoDB primary loss and re-election")

    blocks, suite_receipts = {}, {}
    for name, (mode, packages) in SUITES[backend].items():
        events = (root / f"{name}.events").read_bytes()
        profile = (root / f"{name}.cover").read_bytes()
        verify_events(map(json.loads, events.splitlines()), packages)
        merge_profile(profile, mode, set(packages), blocks)
        suite_receipts[name] = {
            "coverage_sha256": sha256(profile).hexdigest(),
            "events_sha256": sha256(events).hexdigest(),
            "required_cases": {package: sorted(cases) for package, cases in packages.items()},
        }
    merged = ("mode: set\n" + "".join(
        f"{position} {size} {int(hit)}\n" for position, (size, hit) in sorted(blocks.items())
    )).encode()
    receipt = {
        "source_commit": commit, "run_id": run_id, "backend": backend, "fixture_cleaned": True,
        "coverage_sha256": sha256(merged).hexdigest(), "suites": suite_receipts,
    }
    if prepare:
        (root / "coverage.out").write_bytes(merged)
        (root / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
    else:
        require((root / "coverage.out").read_bytes() == merged, "merged coverage differs from test counters")
        require(json.loads((root / "receipt.json").read_bytes()) == receipt, "relay receipt differs from original evidence")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("backend", choices=SUITES)
    parser.add_argument("commit")
    parser.add_argument("run_id")
    parser.add_argument("--prepare", action="store_true")
    args = parser.parse_args()
    try:
        verify(args.root, args.backend, args.commit, args.run_id, args.prepare)
    except (ValueError, KeyError, OSError) as error:
        parser.exit(1, f"{args.backend}: {error}\n")
