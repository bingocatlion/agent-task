import copy
import unittest

from summarize import SCHEMA, UINT64_MAX, summarize, summarize_native_cpu


def section(**counters):
    return {"status": "ok", "raw": {name: str(value) for name, value in counters.items()}}


def fixture():
    perf_frequency = 3_000_000
    large = 2**60
    first_clock = {
        "Timestamp_PerfTime": large, "Frequency_PerfTime": perf_frequency,
        "Timestamp_Sys100NS": large, "Frequency_Sys100NS": 10_000_000,
    }
    second_clock = {**first_clock, "Timestamp_PerfTime": large + 6_000_000, "Timestamp_Sys100NS": large + 20_000_000}
    first = {
        "schema": SCHEMA, "drive_letter": "H",
        "observed_start_utc": "2027-01-01T00:00:00.0000000Z",
        "observed_end_utc": "2027-01-01T00:00:00.2000000Z",
        "boot": {"status": "ok", "utc": "2026-12-31T11:00:00.0000000Z"},
        "physical_disk": {"disk_number": 7, **section(
            **first_clock, DiskReadsPersec=large, DiskWritesPersec=20, DiskTransfersPersec=20,
            DiskReadBytesPersec=100, DiskWriteBytesPersec=100, AvgDisksecPerRead=large,
            AvgDisksecPerRead_Base=30, AvgDisksecPerWrite=large, AvgDisksecPerWrite_Base=40,
            AvgDisksecPerTransfer=large, AvgDisksecPerTransfer_Base=70, AvgDiskQueueLength=large,
            AvgDiskReadQueueLength=large, AvgDiskWriteQueueLength=large, CurrentDiskQueueLength=0)},
        "system": section(**first_clock, ProcessorQueueLength=1, ContextSwitchesPersec=300, SystemCallsPersec=100),
        "processor_total": section(**first_clock, PercentProcessorTime=large, PercentPrivilegedTime=large,
            PercentInterruptTime=large, PercentDPCTime=large, InterruptsPersec=300, DPCsQueuedPersec=200),
        "vm_processes": {"status": "ok", "processes": [{
            "name": "vmmemwsl", "process_id": 99, **section(**first_clock, ElapsedTime=500, PercentProcessorTime=large,
                PercentUserTime=large, PercentPrivilegedTime=large, IOReadBytesPersec=100, IOReadOperationsPersec=10,
                IOWriteBytesPersec=100, IOWriteOperationsPersec=30, PageFaultsPersec=300, WorkingSet=1024, ThreadCount=3),
        }]},
    }
    last = copy.deepcopy(first)
    last["observed_start_utc"] = "2027-01-01T00:00:02.0000000Z"
    last["observed_end_utc"] = "2027-01-01T00:00:02.2000000Z"
    last["physical_disk"] = {"disk_number": 7, **section(
        **second_clock, DiskReadsPersec=large + 10, DiskWritesPersec=30, DiskTransfersPersec=40,
        DiskReadBytesPersec=10100, DiskWriteBytesPersec=8100, AvgDisksecPerRead=large + 60_000,
        AvgDisksecPerRead_Base=40, AvgDisksecPerWrite=large + 90_000, AvgDisksecPerWrite_Base=50,
        AvgDisksecPerTransfer=large + 150_000, AvgDisksecPerTransfer_Base=90,
        AvgDiskQueueLength=large + 40_000_000, AvgDiskReadQueueLength=large + 10_000_000,
        AvgDiskWriteQueueLength=large + 30_000_000, CurrentDiskQueueLength=4)}
    last["system"] = section(**second_clock, ProcessorQueueLength=8, ContextSwitchesPersec=700, SystemCallsPersec=300)
    last["processor_total"] = section(**second_clock, PercentProcessorTime=large + 12_000_000,
        PercentPrivilegedTime=large + 2_000_000, PercentInterruptTime=large + 400_000,
        PercentDPCTime=large + 200_000, InterruptsPersec=400, DPCsQueuedPersec=300)
    last["vm_processes"] = {"status": "ok", "processes": [{
        "name": "vmmemwsl", "process_id": 99, **section(**second_clock, ElapsedTime=500, PercentProcessorTime=large + 35_000_000,
            PercentUserTime=large + 20_000_000, PercentPrivilegedTime=large + 15_000_000, IOReadBytesPersec=90100,
            IOReadOperationsPersec=70, IOWriteBytesPersec=60100, IOWriteOperationsPersec=60, PageFaultsPersec=320,
            WorkingSet=2048, ThreadCount=6),
    }]}
    return first, last


class HostCounterTests(unittest.TestCase):
    def test_counter_units_and_lossless_64_bit_values(self):
        result = summarize(*fixture())
        self.assertEqual(result["status"], "ok")
        disk = result["physical_disk"]["metrics"]
        self.assertEqual(disk["reads_per_second"]["value"], 5)
        self.assertEqual(disk["write_bytes_per_second"]["value"], 4000)
        self.assertEqual(disk["avg_read_latency_ms"]["value"], 2)
        self.assertEqual(disk["avg_write_latency_ms"]["value"], 3)
        self.assertEqual(disk["avg_transfer_latency_ms"]["value"], 2.5)
        self.assertEqual(disk["avg_queue_length"]["value"], 2)
        self.assertEqual(disk["avg_read_queue_length"]["value"], 0.5)
        self.assertEqual(disk["avg_write_queue_length"]["value"], 1.5)
        self.assertEqual(disk["current_queue_length"], {"status": "ok", "before": 0, "after": 4})
        self.assertEqual(result["system"]["metrics"]["context_switches_per_second"]["value"], 200)
        self.assertEqual(result["processor_total"]["metrics"]["busy_percent"]["value"], 40)
        process = result["vm_processes"]["processes"][0]["metrics"]
        self.assertEqual(process["cpu_processor_percent"]["value"], 175)
        self.assertEqual(process["io_read_bytes_per_second"]["value"], 45000)

    def test_missing_reset_wrap_and_no_activity_are_explicit(self):
        first, last = fixture()
        last["physical_disk"]["raw"].update(AvgDisksecPerWrite_Base="40", DiskReadsPersec="1",
                                             DiskTransfersPersec=str(UINT64_MAX + 1))
        del last["physical_disk"]["raw"]["AvgDiskReadQueueLength"]
        result = summarize(first, last)["physical_disk"]["metrics"]
        self.assertEqual(result["avg_write_latency_ms"]["reason"], "no_matching_disk_operations")
        self.assertEqual(result["reads_per_second"]["reason"], "counter_reset_or_wrapped")
        self.assertEqual(result["transfers_per_second"]["reason"], "counter_unavailable")
        self.assertEqual(result["avg_read_queue_length"]["reason"], "counter_unavailable")
        self.assertEqual(result["avg_write_queue_length"]["value"], 1.5)

    def test_clock_changed_or_stopped(self):
        first, last = fixture()
        last["physical_disk"]["raw"]["Frequency_PerfTime"] = "10000000"
        last["physical_disk"]["raw"]["Timestamp_Sys100NS"] = first["physical_disk"]["raw"]["Timestamp_Sys100NS"]
        fields = summarize(first, last)["physical_disk"]["metrics"]
        self.assertEqual(fields["reads_per_second"]["reason"], "counter_frequency_invalid_or_changed")
        self.assertEqual(fields["avg_queue_length"]["reason"], "nonpositive_observation_interval")

    def test_wrong_or_missing_disk_identity_cannot_match(self):
        for changed in ({"status": "unavailable"}, {"status": "ok", "disk_number": 14}):
            first, last = fixture()
            last["physical_disk"] = changed
            result = summarize(first, last)
            self.assertEqual(result["physical_disk"]["reason"], "disk_mapping_missing_or_changed")
            self.assertEqual(result["system"]["metrics"]["processor_queue_length"]["after"], 8)

    def test_same_process_id_reused_and_other_process_unavailable(self):
        first, last = fixture()
        last["vm_processes"]["processes"][0]["raw"]["ElapsedTime"] = "501"
        result = summarize(first, last)["vm_processes"]["processes"][0]
        self.assertEqual(result["reason"], "process_restarted")
        last["vm_processes"] = {"status": "unavailable"}
        self.assertEqual(summarize(first, last)["vm_processes"]["status"], "unavailable")

    def test_boot_change_or_reverse_observation_cannot_produce_delta(self):
        first, last = fixture()
        self.assertEqual(summarize(last, first)["reason"], "observation_order_invalid")
        for marker, expected in (({"status": "unavailable"}, "boot_identity_unavailable"),
                                 ({"status": "ok", "utc": "2027-01-01T00:00:01.0000000Z"}, "boot_identity_changed")):
            last["boot"] = marker
            self.assertEqual(summarize(first, last)["reason"], expected)

    def test_nonallowlisted_process_name_is_rejected(self):
        first, last = fixture()
        last["vm_processes"]["processes"][0]["name"] = "personal-process"
        with self.assertRaisesRegex(ValueError, "unexpected process identity"):
            summarize(first, last)


class NativeProcessorTests(unittest.TestCase):
    def test_busy_and_privileged_deltas_exclude_idle_from_kernel(self):
        first = self.point(0, 100, 120, 50)
        last = self.point(2, 200, 260, 110)
        result = summarize_native_cpu(first, last)
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["metrics"]["busy_percent"]["value"], 50)
        self.assertEqual(result["metrics"]["privileged_percent"]["value"], 20)
        self.assertEqual(result["metrics"]["user_percent"]["value"], 30)

    def test_invalid_scope_clock_and_counters_remain_unavailable(self):
        first = self.point(0, 100, 120, 50)
        last = self.point(2, 200, 260, 110)
        cases = (
            (first, self.point(2, 99, 260, 110), "counter_reset_or_wrapped"),
            (first, self.point(2, 300, 260, 110), "native_cpu_counter_relationship_invalid"),
            (last, first, "native_cpu_observation_order_invalid"),
            (first, {**last, "processor_groups": 2}, "native_cpu_scope_unverified"),
        )
        for before, after, reason in cases:
            with self.subTest(reason=reason):
                self.assertEqual(summarize_native_cpu(before, after), {"status": "unavailable", "reason": reason})

    @staticmethod
    def point(second, idle, kernel, user):
        stamp = f"2027-01-02T00:00:{second:02}.0000000Z"
        return {"status": "ok", "source": "get_system_times", "processor_groups": 1,
                "observed_start_utc": stamp, "observed_end_utc": stamp,
                "raw": {"Idle100NS": str(idle), "Kernel100NS": str(kernel), "User100NS": str(user)}}


if __name__ == "__main__":
    unittest.main()
