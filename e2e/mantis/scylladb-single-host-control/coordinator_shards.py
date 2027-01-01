"""Reduce ScyllaDB's per-shard coordinator CAS read histograms."""
import argparse
import json
import math
from pathlib import Path
import re


FAMILY = "scylla_storage_proxy_coordinator_cas_read_latency"
SERIES = re.compile(rf"{FAMILY}_(bucket|count)\{{([^}}]*)\}}\s+(\S+)")
SLOW_BOUNDARY_US = 131072


def read_histograms(lines):
    shards = {}
    for line in lines:
        match = SERIES.fullmatch(line)
        if match is None:
            continue
        kind, label_text, raw_count = match.groups()
        labels = dict(re.findall(r'(\w+)="([^"]*)"', label_text))
        shard = int(labels.pop("shard"))
        assert shard >= 0
        value = float(raw_count)
        assert value >= 0 and value.is_integer()
        upper = float(labels.pop("le")) if kind == "bucket" else "count"
        series = tuple(sorted(labels.items()))
        counters = shards.setdefault(shard, {}).setdefault(series, {})
        assert upper not in counters, (shard, upper)
        counters[upper] = int(value)
    assert shards, "No per-shard CAS read histograms were returned"
    return shards


def summarize(before, after):
    assert before.keys() == after.keys(), "Coordinator shards changed between snapshots"
    summaries = []
    for shard, current_series in sorted(after.items()):
        assert before[shard].keys() == current_series.keys(), (shard, "metric series changed")
        totals = {}
        for series, current in current_series.items():
            prior = before[shard][series]
            assert prior.keys() == current.keys(), (shard, "histogram layout changed")
            assert not totals or totals.keys() == current.keys(), (shard, "series have different bounds")
            for upper, current_count in current.items():
                delta = current_count - prior[upper]
                assert delta >= 0, (shard, "histogram counter reset")
                totals[upper] = totals.get(upper, 0) + delta
        count = totals["count"]
        bounds = sorted(key for key in totals if key != "count")
        assert bounds[-1] == math.inf and SLOW_BOUNDARY_US in bounds
        buckets = [totals[upper] for upper in bounds]
        assert count == buckets[-1] and buckets[0] >= 0 and buckets == sorted(buckets), shard
        p95 = None
        if count:
            rank = math.ceil(count * .95)
            index = next(index for index, cumulative in enumerate(buckets) if cumulative >= rank)
            lower = bounds[index - 1] if index else 0
            upper = bounds[index]
            p95 = [lower / 1000, upper / 1000 if math.isfinite(upper) else None]
        slow_count = count - totals[SLOW_BOUNDARY_US]
        summaries.append({"shard": shard, "operations": count, "p95_bucket_ms": p95,
                          "operations_above_131_072_ms": slow_count})
    return summaries


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    args = parser.parse_args()
    before = read_histograms(args.before.read_text().splitlines())
    after = read_histograms(args.after.read_text().splitlines())
    print(json.dumps(summarize(before, after), indent=2))
