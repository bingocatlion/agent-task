"""Reduce bounded guest ScyllaDB I/O queue counters within one member's scrape window."""

from collections import Counter
from decimal import Decimal, localcontext
import re


COUNTERS = (
    "dispatch_queue_delay_seconds",
    "completion_execution_seconds",
    "dispatched_operations",
    "dispatched_read_operations",
    "dispatched_write_operations",
)
IO_CLASSES = (
    "background_reclaim", "commitlog", "compaction", "main", "memtable", "schema_commitlog", "sl:default", "streaming",
)
GUEST_MOUNTS = ("unspecified", "guest_root", "scylla_volume")
DECIMAL_VALUE = re.compile(r"\d+(?:\.\d+)?(?:[eE][+-]?\d{1,3})?", re.ASCII)
ROW_LIMIT = 4096


def read_counter(value, counter):
    if not isinstance(value, str) or len(value) > 40 or not DECIMAL_VALUE.fullmatch(value):
        return None
    number = Decimal(value)
    if counter.endswith("_seconds"):
        return number if number <= Decimal("1e30") else None
    if number > 2**64 - 1 or number != number.to_integral_value():
        return None
    return number


def read_window(snapshot):
    if snapshot is None:
        return {"status": "not_collected"}, {}, Counter()
    if not isinstance(snapshot, dict):
        return {"status": "invalid_snapshot"}, {}, Counter()
    if snapshot.get("status") == "series_limit_exceeded":
        return {"status": "series_limit_exceeded"}, {}, Counter()
    rows = snapshot.get("rows")
    excluded = snapshot.get("excluded_rows")
    if (snapshot.get("status") != "collected" or not isinstance(rows, list) or type(excluded) is not int or
            excluded < 0 or len(rows) + excluded > ROW_LIMIT):
        return {"status": "invalid_snapshot"}, {}, Counter()

    values = {}
    occurrences = Counter()
    for row in rows:
        if not isinstance(row, dict):
            excluded += 1
            continue
        counter, io_class, shard, group, mount = (
            row.get(key) for key in ("counter", "io_class", "shard_id", "io_group_id", "guest_mount")
        )
        if (counter not in COUNTERS or io_class not in IO_CLASSES or mount not in GUEST_MOUNTS or
                type(shard) is not int or not 0 <= shard <= 65535 or type(group) is not int or not 0 <= group <= 65535):
            excluded += 1
            continue
        key = (counter, io_class, shard, group, mount)
        occurrences[key] += 1
        values[key] = read_counter(row.get("value"), counter)
    return {"status": "collected", "excluded_rows": excluded}, values, occurrences


def summarize_io_queue(earlier, later):
    if earlier is None and later is None:
        return None
    before, start, start_counts = read_window(earlier)
    after, end, end_counts = read_window(later)
    counters = {counter: {"status": "unavailable", "series": []} for counter in COUNTERS}
    for key in sorted(start.keys() | end.keys()):
        counter, io_class, shard, group, mount = key
        delta = None
        if start_counts[key] > 1 or end_counts[key] > 1:
            status = "duplicate_series"
        elif key not in start:
            status = "missing_before"
        elif key not in end:
            status = "missing_after"
        elif start[key] is None or end[key] is None:
            status = "invalid_counter"
        elif end[key] < start[key]:
            status = "counter_decreased"
        else:
            with localcontext() as context:
                context.prec = 80
                change = end[key] - start[key]
            delta = float(change) if counter.endswith("_seconds") else int(change)
            status = "observed"
        counters[counter]["series"].append({
            "io_class": io_class, "shard_id": shard, "io_group_id": group, "guest_mount": mount,
            "status": status, "delta": delta,
        })

    for counter in counters.values():
        statuses = {row["status"] for row in counter["series"]}
        if "observed" in statuses:
            counter["status"] = "observed" if statuses == {"observed"} else "partial"
    statuses = {counter["status"] for counter in counters.values()}
    if statuses == {"unavailable"}:
        status = "unavailable"
    elif statuses == {"observed"} and not before["excluded_rows"] and not after["excluded_rows"]:
        status = "observed"
    else:
        status = "partial"
    return {"scope": "diagnostic_only", "status": status, "before": before, "after": after, "counters": counters}
