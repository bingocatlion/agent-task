# SPDX-License-Identifier: GPL-3.0-only
"""Bind Go coverage from the installed-CLI protocol suite to its exact tests."""

import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import re


EXPECTED = {
    "agentflow/internal/httpapi": {
        "TestAssistantNativeProviderGateway",
        "TestAssistantNativeProviderGateway/codex",
        "TestAssistantNativeProviderGateway/claude",
        "TestFeatureModelsWithoutCodeBuddy",
        *{
            "TestFeatureModelsWithoutCodeBuddy/" + name
            for name in ("eval", "approval", "report", "bot", "clarification")
        },
    },
    "agentflow/internal/runtime": {
        "TestNativeProviderCustomGateway",
        "TestNativeProviderCustomGateway/codex",
        "TestNativeProviderCustomGateway/claude-code",
    },
}
REQUIRED_SOURCES = {
    "agentflow/internal/httpapi/assistant_engine_cli.go",
    "agentflow/internal/httpapi/clarify_source.go",
    "agentflow/internal/runtime/provider_codex.go",
    "agentflow/internal/runtime/provider_claude.go",
}


def verify_events(log):
    tests = {(package, name): Counter() for package, names in EXPECTED.items() for name in names}
    packages = {package: Counter() for package in EXPECTED}
    with log.open(encoding="utf-8") as stream:
        for line in stream:
            item = json.loads(line)
            action = item.get("Action")
            if action not in {"run", "pass", "fail", "skip"}:
                continue
            package, test = item.get("Package"), item.get("Test")
            if test is None and package in packages:
                packages[package][action] += 1
            elif (package, test) in tests:
                tests[package, test][action] += 1
            else:
                raise ValueError("Unexpected test event in the pinned native CLI suite")
    for (package, name), actions in tests.items():
        if actions != Counter({"run": 1, "pass": 1}):
            raise ValueError(f"{package}::{name} did not run and pass exactly once")
    for package, actions in packages.items():
        if actions != Counter({"pass": 1}):
            raise ValueError(f"{package} did not report exactly one package pass")


def profile_evidence(profile):
    digest = sha256()
    covered = set()
    with profile.open("rb") as stream:
        first = stream.readline()
        if first.strip() != b"mode: set":
            raise ValueError("Native CLI coverage profile must use set mode")
        digest.update(first)
        for raw in stream:
            digest.update(raw)
            location, statements, hits = raw.decode("utf-8").split()
            path, coordinates = location.rsplit(":", 1)
            if not re.fullmatch(r"[0-9]+\.[0-9]+,[0-9]+\.[0-9]+", coordinates):
                raise ValueError("Malformed native CLI coverage block")
            if int(statements) > 0 and int(hits) > 0 and path in REQUIRED_SOURCES:
                covered.add(path)
    if absent := REQUIRED_SOURCES - covered:
        raise ValueError("Required native CLI paths without measured coverage: " + ", ".join(sorted(absent)))
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile", type=Path)
    parser.add_argument("proof", type=Path)
    parser.add_argument("--source", required=True)
    parser.add_argument("--events", type=Path)
    args = parser.parse_args()
    if not re.fullmatch("[a-f0-9]{40}", args.source):
        parser.error("Expected the full checked-out source commit")
    try:
        record = {
            "source_commit": args.source,
            "profile_sha256": profile_evidence(args.profile),
            "required_sources": sorted(REQUIRED_SOURCES),
            "passed_tests": {package: sorted(names) for package, names in EXPECTED.items()},
        }
        if args.events is None:
            if json.loads(args.proof.read_text(encoding="utf-8")) != record:
                raise ValueError("Native CLI proof does not match the candidate and coverage profile")
        else:
            verify_events(args.events)
            with args.proof.open("x", encoding="utf-8") as out:
                out.write(json.dumps(record, indent=2) + "\n")
    except (OSError, ValueError) as exc:
        parser.exit(1, str(exc) + "\n")


if __name__ == "__main__":
    main()
