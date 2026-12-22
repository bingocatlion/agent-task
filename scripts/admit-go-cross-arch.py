# SPDX-License-Identifier: GPL-3.0-only
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
import re
import sys
from tempfile import NamedTemporaryFile


COORDINATES = re.compile(r"[0-9]+\.[0-9]+,[0-9]+\.[0-9]+")
EXCLUDED_PREFIXES = ("agentflow/cmd/", "agentflow/deploy/")
CATEGORIES = ("added", "already_covered", "filtered_by_gate", "arm_only", "block_map_mismatch")


def read_profiles(paths):
    files = defaultdict(dict)
    for path in paths:
        with path.open() as stream:
            if stream.readline().strip() != "mode: set":
                raise ValueError(f"expected set mode in coverage profile: {path}")
            rows = 0
            for number, line in enumerate(stream, start=2):
                try:
                    location, statement_count, hits = line.split()
                    filename, coordinates = location.rsplit(":", 1)
                    statement_count, hits = int(statement_count), int(hits)
                    if not filename.endswith(".go") or not COORDINATES.fullmatch(coordinates):
                        raise ValueError
                    if statement_count < 0 or hits < 0:
                        raise ValueError
                except ValueError:
                    raise ValueError(f"malformed coverage block: {path}:{number}") from None
                previous_count, covered = files[filename].get(coordinates, (statement_count, False))
                if previous_count != statement_count:
                    raise ValueError(f"coverage profiles disagree on statement count: {location}")
                files[filename][coordinates] = (statement_count, covered or hits > 0)
                rows += 1
            if not rows:
                raise ValueError(f"coverage profile has no blocks: {path}")
    return files


def statement_map(blocks):
    return {coordinates: count for coordinates, (count, _) in blocks.items()}


def admit(amd64, arm64, required_files, stream):
    for filename in required_files:
        original = amd64.get(filename, {})
        observed = arm64.get(filename, {})
        if (filename.startswith(EXCLUDED_PREFIXES) or not original or
                statement_map(original) != statement_map(observed) or
                not any(count > 0 and covered for count, covered in observed.values())):
            raise ValueError(f"required ARM64 file has no compatible covered statements: {filename}")

    blocks = Counter()
    statements = Counter()
    added_by_file = Counter()
    stream.write("mode: set\n")
    for filename, observed in sorted(arm64.items()):
        original = amd64.get(filename)
        excluded = None
        if filename.startswith(EXCLUDED_PREFIXES):
            excluded = "filtered_by_gate"
        elif original is None:
            excluded = "arm_only"
        elif statement_map(original) != statement_map(observed):
            excluded = "block_map_mismatch"

        for coordinates, (count, covered) in sorted(observed.items()):
            if not covered:
                continue
            if excluded:
                category = excluded
            elif original[coordinates][1]:
                category = "already_covered"
            else:
                category = "added"
                stream.write(f"{filename}:{coordinates} {count} 1\n")
                added_by_file[filename] += count
            blocks[category] += 1
            statements[category] += count

    return {
        "unique_arm64_hits": {
            category: {"blocks": blocks[category], "statements": statements[category]}
            for category in CATEGORIES
        },
        "added_by_file": dict(added_by_file),
    }


def main():
    parser = argparse.ArgumentParser(description="Admit ARM64 hits for identical amd64 Go coverage blocks.")
    parser.add_argument("--amd64-profile", type=Path, action="append", required=True)
    parser.add_argument("--arm64-profile", type=Path, action="append", required=True)
    parser.add_argument("--require-covered-file", action="append", default=[])
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.out.exists() and any(args.out.samefile(path) for path in args.amd64_profile + args.arm64_profile):
        raise ValueError("output aliases an input coverage profile")
    amd64 = read_profiles(args.amd64_profile)
    arm64 = read_profiles(args.arm64_profile)
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=args.out.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            report = admit(amd64, arm64, args.require_covered_file, stream)
            stream.close()
            temporary.replace(args.out)
        finally:
            temporary.unlink(missing_ok=True)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError) as error:
        print(error, file=sys.stderr)
        sys.exit(2)
