#!/usr/bin/env python3
"""Summarize two diagnostic Windows snapshots without using wall time for rates."""

import argparse
from fractions import Fraction
import json
from pathlib import Path
import re


SCHEMA = "mantis_windows_host_counters_v1"
UINT64_MAX = 2**64 - 1
UTC = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{7}Z")
PROCESS_NAMES = {
    "vmmemwsl", "vmmem", "wslhost", "wslservice", "com.docker.backend",
    "com.docker.proxy", "docker desktop", "dockerd",
}


class CounterUnavailable(ValueError):
    pass


def uint64(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{1,20}", value):
        raise CounterUnavailable("counter_unavailable")
    integer = int(value)
    if integer > UINT64_MAX:
        raise CounterUnavailable("counter_unavailable")
    return integer


class SampleWindow:
    def __init__(self, before, after):
        self.before = before.get("raw", {})
        self.after = after.get("raw", {})

    def value(self, sample, key):
        return uint64(sample.get(key))

    def delta(self, key):
        change = self.value(self.after, key) - self.value(self.before, key)
        if change < 0:
            raise CounterUnavailable("counter_reset_or_wrapped")
        return change

    def frequency(self, key):
        old = self.value(self.before, key)
        new = self.value(self.after, key)
        if not old or old != new:
            raise CounterUnavailable("counter_frequency_invalid_or_changed")
        return new

    def clock_ticks(self, timer):
        count = self.delta("Timestamp_" + timer)
        if not count:
            raise CounterUnavailable("nonpositive_observation_interval")
        return count

    def rate(self, key):
        return Fraction(self.delta(key) * self.frequency("Frequency_PerfTime"), self.clock_ticks("PerfTime"))

    def average_disk_ms(self, key):
        count = self.delta(key + "_Base")
        if not count:
            raise CounterUnavailable("no_matching_disk_operations")
        self.clock_ticks("PerfTime")
        return Fraction(1000 * self.delta(key), self.frequency("Frequency_PerfTime") * count)

    def disk_queue(self, key):
        self.require_100ns_frequency()
        return Fraction(self.delta(key), self.clock_ticks("Sys100NS"))

    def require_100ns_frequency(self):
        if self.frequency("Frequency_Sys100NS") != 10_000_000:
            raise CounterUnavailable("counter_frequency_invalid_or_changed")

    def percent_time(self, key, inverse=False, maximum_one_cpu=True):
        self.require_100ns_frequency()
        ratio = Fraction(self.delta(key), self.clock_ticks("Sys100NS"))
        if maximum_one_cpu and ratio > 1:
            raise CounterUnavailable("counter_exceeds_elapsed_time")
        return 100 * (1 - ratio if inverse else ratio)

    def gauge(self, key):
        return self.value(self.before, key), self.value(self.after, key)


def metric(calculation):
    try:
        return {"status": "ok", "value": round(float(calculation()), 6)}
    except CounterUnavailable as exc:
        return {"status": "unavailable", "reason": str(exc)}


def gauge(window, key):
    try:
        first, last = window.gauge(key)
        return {"status": "ok", "before": first, "after": last}
    except CounterUnavailable as exc:
        return {"status": "unavailable", "reason": str(exc)}


def summarize_window(before, after, calculate):
    if any(window.get("status") not in {"ok", "partial"} for window in (before, after)):
        return {"status": "unavailable", "reason": "counter_section_unavailable"}
    return {"status": "ok", "metrics": calculate(SampleWindow(before, after))}


def summarize_disk(window):
    rates = {
        "reads_per_second": "DiskReadsPersec", "writes_per_second": "DiskWritesPersec",
        "transfers_per_second": "DiskTransfersPersec", "read_bytes_per_second": "DiskReadBytesPersec",
        "write_bytes_per_second": "DiskWriteBytesPersec",
    }
    latency = {f"avg_{kind}_latency_ms": "AvgDisksecPer" + kind.title() for kind in ("read", "write", "transfer")}
    queues = {"avg_queue_length": "AvgDiskQueueLength", "avg_read_queue_length": "AvgDiskReadQueueLength",
              "avg_write_queue_length": "AvgDiskWriteQueueLength"}
    return {
        **{label: metric(lambda: window.rate(key)) for label, key in rates.items()},
        **{label: metric(lambda: window.average_disk_ms(key)) for label, key in latency.items()},
        **{label: metric(lambda: window.disk_queue(key)) for label, key in queues.items()},
        "current_queue_length": gauge(window, "CurrentDiskQueueLength"),
    }


def summarize_system(window):
    return {
        "context_switches_per_second": metric(lambda: window.rate("ContextSwitchesPersec")),
        "system_calls_per_second": metric(lambda: window.rate("SystemCallsPersec")),
        "processor_queue_length": gauge(window, "ProcessorQueueLength"),
    }


def summarize_cpu(window):
    return {
        "busy_percent": metric(lambda: window.percent_time("PercentProcessorTime", inverse=True)),
        "privileged_percent": metric(lambda: window.percent_time("PercentPrivilegedTime")),
        "interrupt_percent": metric(lambda: window.percent_time("PercentInterruptTime")),
        "dpc_percent": metric(lambda: window.percent_time("PercentDPCTime")),
        "interrupts_per_second": metric(lambda: window.rate("InterruptsPersec")),
        "dpcs_queued_per_second": metric(lambda: window.rate("DPCsQueuedPersec")),
    }


def summarize_native_cpu(before, after):
    if [item.get("status") for item in (before, after)] != ["ok", "ok"]:
        return {"status": "unavailable", "reason": "native_cpu_unavailable"}
    if any(item.get("source") != "get_system_times" or item.get("processor_groups") != 1 for item in (before, after)):
        return {"status": "unavailable", "reason": "native_cpu_scope_unverified"}
    stamps = [item.get(field) for item in (before, after) for field in ("observed_start_utc", "observed_end_utc")]
    if any(not isinstance(item, str) or not UTC.fullmatch(item) for item in stamps) or not stamps[0] <= stamps[1] < stamps[2] <= stamps[3]:
        return {"status": "unavailable", "reason": "native_cpu_observation_order_invalid"}
    window = SampleWindow(before, after)
    try:
        idle, kernel, user = (window.delta(key) for key in ("Idle100NS", "Kernel100NS", "User100NS"))
        total = kernel + user
        if total <= 0 or idle > kernel:
            raise CounterUnavailable("native_cpu_counter_relationship_invalid")
    except CounterUnavailable as error:
        return {"status": "unavailable", "reason": str(error)}
    return {"status": "ok", "source": "get_system_times", "processor_groups": 1,
            "first_observed_utc": stamps[1], "last_observed_utc": stamps[3],
            "metrics": {"busy_percent": metric(lambda: Fraction(100 * (total - idle), total)),
                        "privileged_percent": metric(lambda: Fraction(100 * (kernel - idle), total)),
                        "user_percent": metric(lambda: Fraction(100 * user, total))}}


def summarize_process(window):
    cpu = {f"cpu_{kind}_percent": "Percent" + kind.title() + "Time" for kind in ("processor", "user", "privileged")}
    rates = {
        "io_read_bytes_per_second": "IOReadBytesPersec", "io_write_bytes_per_second": "IOWriteBytesPersec",
        "io_reads_per_second": "IOReadOperationsPersec", "io_writes_per_second": "IOWriteOperationsPersec",
        "page_faults_per_second": "PageFaultsPersec",
    }
    return {
        **{label: metric(lambda: window.percent_time(key, maximum_one_cpu=False)) for label, key in cpu.items()},
        **{label: metric(lambda: window.rate(key)) for label, key in rates.items()},
        "working_set_bytes": gauge(window, "WorkingSet"),
        "threads": gauge(window, "ThreadCount"),
    }


def process_map(section):
    by_identity = {}
    for process in section.get("processes", []):
        key = (process["name"], process["process_id"])
        if key[0] not in PROCESS_NAMES or type(key[1]) is not int or not 0 < key[1] <= 2**32 - 1:
            raise ValueError("unexpected process identity")
        if key in by_identity:
            raise ValueError("duplicate process observation")
        by_identity[key] = process
    return by_identity


def process_start(process):
    return uint64(process.get("raw", {}).get("ElapsedTime"))


def compare_processes(before, after):
    if before.get("status") != "ok" or after.get("status") != "ok":
        return {"status": "unavailable", "reason": "vm_process_observation_unavailable", "processes": []}
    left, right = process_map(before), process_map(after)
    results = []
    for key in sorted(left.keys() | right.keys()):
        identity = {"name": key[0], "process_id": key[1]}
        if key not in left:
            result = {"status": "appeared"}
        elif key not in right:
            result = {"status": "disappeared"}
        else:
            try:
                if process_start(left[key]) != process_start(right[key]):
                    raise CounterUnavailable("process_restarted")
                result = summarize_window(left[key], right[key], summarize_process)
            except CounterUnavailable as exc:
                result = {"status": "unavailable", "reason": str(exc)}
        results.append({**identity, **result})
    return {"status": "ok", "processes": results}


def summarize(before, after):
    for sample in (before, after):
        if sample.get("schema") != SCHEMA or sample.get("drive_letter") != "H":
            raise ValueError("expected two Windows H: snapshots of the same schema")
        for key in ("observed_start_utc", "observed_end_utc"):
            if not isinstance(sample.get(key), str) or not UTC.fullmatch(sample[key]):
                raise ValueError("invalid observation timestamp")
        if sample["observed_start_utc"] > sample["observed_end_utc"]:
            raise ValueError("invalid snapshot collection interval")
    result = {"schema": SCHEMA + "_delta", "scope": "diagnostic_only", "drive_letter": "H",
              "before_observed_utc": before["observed_end_utc"],
              "after_observed_utc": after["observed_end_utc"]}
    boot = [s.get("boot", {}) for s in (before, after)]
    if any(marker.get("status") != "ok" or not marker.get("utc") for marker in boot):
        return {**result, "status": "unavailable", "reason": "boot_identity_unavailable"}
    if boot[0]["utc"] != boot[1]["utc"]:
        return {**result, "status": "unavailable", "reason": "boot_identity_changed"}
    if before["observed_end_utc"] >= after["observed_start_utc"]:
        return {**result, "status": "unavailable", "reason": "observation_order_invalid"}
    disk, next_disk = (s.get("physical_disk", {}) for s in (before, after))
    number = disk.get("disk_number")
    if type(number) is not int or not 0 <= number <= 2**32 - 1 or number != next_disk.get("disk_number"):
        disk_result = {"status": "unavailable", "reason": "disk_mapping_missing_or_changed"}
    else:
        disk_result = {"disk_number": number, **summarize_window(disk, next_disk, summarize_disk)}
    return {
        **result, "status": "ok", "physical_disk": disk_result,
        "system": summarize_window(before.get("system", {}), after.get("system", {}), summarize_system),
        "processor_total": summarize_window(before.get("processor_total", {}), after.get("processor_total", {}), summarize_cpu),
        "vm_processes": compare_processes(before.get("vm_processes", {}), after.get("vm_processes", {})),
        "native_processor_total": summarize_native_cpu(before.get("native_processor_total", {}), after.get("native_processor_total", {})),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    args = parser.parse_args()
    try:
        before = json.loads(args.before.read_text(encoding="utf-8-sig"))
        after = json.loads(args.after.read_text(encoding="utf-8-sig"))
        result = summarize(before, after)
    except (KeyError, TypeError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(result, ensure_ascii=True, indent=2))


if __name__ == "__main__":
    main()
