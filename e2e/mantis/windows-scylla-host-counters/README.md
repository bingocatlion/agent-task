# ScyllaDB Windows host counter snapshots

Use this diagnostic helper at the two existing boundaries around a measured fixture wave. The collector reads host counters through local Windows interfaces and writes one JSON observation to standard output. Capture once per boundary through the existing approved fixture controller. Keep the resulting JSON with the capacity diagnostics.

The collector maps H: to the Windows disk number returned by <code>Get-Partition</code> and requires exactly one <code>Win32_PerfRawData_PerfDisk_PhysicalDisk</code> instance with that number. The mapping identifies the disk visible to Windows. An OS-managed composite or virtual disk may represent multiple devices. The JSON includes the numeric disk identity, host scheduling counters and the allowlisted VM and Docker process counters. An ephemeral numeric PID and raw process start marker distinguish process instances.

## Capture and compare

Invoke Windows PowerShell 5.1 locally on the approved host. Use <code>-NoProfile</code> to keep profile output out of the JSON.

    powershell.exe -NoProfile -NonInteractive -File snapshot.ps1

Save the two JSON outputs as <code>before.json</code> and <code>after.json</code>, then compare them on the controller.

    python3 -B summarize.py before.json after.json

Raw counters travel as decimal strings to preserve unsigned 64-bit precision. Deltas require the same boot timestamp and ordered observations. Disk deltas also require the same Windows disk number. Each provider's own timestamps and frequencies time its section. The CIM calls are sequential and produce separate observation instants.

| Metric | Calculation |
| --- | --- |
| Disk operations/s and bytes/s, context switches/s, page faults/s, and process I/O rates | Divide the cumulative delta by ΔTimestamp_PerfTime / Frequency_PerfTime in seconds. |
| Average disk read, write and transfer latency | Divide the matching AvgDisksecPer* numerator delta by the unchanged Frequency_PerfTime and the matching base delta. Multiply by 1,000 for milliseconds. |
| Average disk read, write and total queue length | Divide the matching AvgDisk*QueueLength delta by ΔTimestamp_Sys100NS. Both use 100 ns units. |
| Disk or CPU current queue, working set and thread count | Record each gauge at both boundaries. |
| Windows aggregate CPU busy | Use the inverse timer 100 × (1 − ΔPercentProcessorTime / ΔTimestamp_Sys100NS). |
| Windows aggregate privileged, interrupt and DPC CPU percentages | Use 100 × Δcounter / ΔTimestamp_Sys100NS. |
| VM process CPU percentages | Use the non-inverse 100 ns timer. A process can use several cores and exceed 100%. |

Missing providers or counters, ambiguous drive mappings, zero I/O denominators, changed frequencies, invalid intervals, decreased counters and reused PIDs produce explicit unavailable results. Decreasing values may indicate resets or wraps. The comparator reports wrapped values as unavailable.

Physical-disk averages cover all workloads on the disk backing H:. VHDX-specific activity and flush percentiles require separate measurements. Process I/O can include network and non-disk devices. Time-aligned host, guest and Scylla counters help localize pressure. Use the measurements to prioritize diagnostics and the full business workload to evaluate release capacity.

See [Microsoft's counter formulas](https://learn.microsoft.com/en-us/windows/desktop/PerfCtrs/calculating-counter-values), [timer types](https://learn.microsoft.com/en-us/windows/win32/wmisdk/timer-algorithm-counter-types), [queue length types](https://learn.microsoft.com/en-us/windows/win32/wmisdk/queue-length-algorithm-counter-types), and [PhysicalDisk raw fields](https://learn.microsoft.com/en-us/previous-versions/aa394308(v=vs.85)).

## Check with local mocks

The Python tests create synthetic JSON values in memory.

    python3 -B -m unittest -v test_summarize.py

The PowerShell test invokes the native parser, verifies the collector's command allowlist and replaces both storage and CIM cmdlets with mocks. The mock supplies synthetic disk and host counter values.

    powershell.exe -NoProfile -NonInteractive -File test-snapshot.ps1

## Native CPU measurement

When the performance counter providers cannot produce host samples, run `snapshot.ps1 -NativeCpuOnly` for an explicitly CPU-only observation. It records three cumulative Windows system CPU counters on machines with one active processor group. The delta reader requires the same boot and ordered samples. It reports the CPU time from that observation window and leaves host disk, scheduler and process counters unavailable. The measurement never qualifies a capacity or recovery result. [Windows system timing API](https://learn.microsoft.com/en-us/windows/desktop/api/processthreadsapi/nf-processthreadsapi-getsystemtimes)
