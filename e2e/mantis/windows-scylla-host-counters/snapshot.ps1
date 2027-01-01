# Read-only Windows PowerShell 5.1 counter observation for an owned RF3 arm.
param([switch]$NativeCpuOnly)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
$Invariant = [Globalization.CultureInfo]::InvariantCulture

function Read-RawCounters {
    param($Row, [string[]]$Names)
    $available = [ordered]@{}
    $missing = @()
    foreach ($name in $Names) {
        $field = $Row.PSObject.Properties[$name]
        $value = [uint64]0
        if ($null -ne $field -and $null -ne $field.Value -and
            [uint64]::TryParse([string]$field.Value, [Globalization.NumberStyles]::None, $Invariant, [ref]$value)) {
            # JSON numbers would lose exact U64 values in some consumers.
            $available[$name] = $value.ToString($Invariant)
        } else {
            $missing += $name
        }
    }
    [ordered]@{
        status = $(if ($missing.Count -eq 0) { 'ok' } elseif ($available.Count -gt 0) { 'partial' } else { 'unavailable' })
        raw = $available
        missing = $missing
    }
}

function Read-PhysicalDiskCounters {
    param([string]$DriveLetter)
    try {
        $partitions = @(Get-Partition -DriveLetter $DriveLetter -ErrorAction Stop)
    } catch {
        return [ordered]@{status = 'unavailable'; reason = 'volume_mapping_query_failed'}
    }
    if ($partitions.Count -ne 1 -or $null -eq $partitions[0].DiskNumber) {
        return [ordered]@{status = 'unavailable'; reason = 'volume_mapping_not_unique'}
    }
    $diskNumber = [uint32]0
    if (![uint32]::TryParse([string]$partitions[0].DiskNumber, [ref]$diskNumber)) {
        return [ordered]@{status = 'unavailable'; reason = 'invalid_disk_number'}
    }

    # PerfDisk names normally start with the OS disk number, e.g. "2 D: H:".
    # Use that number, never a drive-letter substring or the aggregate _Total.
    $names = @('Timestamp_PerfTime','Frequency_PerfTime','Timestamp_Sys100NS','Frequency_Sys100NS',
        'DiskReadsPersec','DiskWritesPersec','DiskTransfersPersec','DiskReadBytesPersec','DiskWriteBytesPersec',
        'AvgDisksecPerRead','AvgDisksecPerRead_Base','AvgDisksecPerWrite','AvgDisksecPerWrite_Base',
        'AvgDisksecPerTransfer','AvgDisksecPerTransfer_Base','AvgDiskQueueLength','AvgDiskReadQueueLength',
        'AvgDiskWriteQueueLength','CurrentDiskQueueLength')
    try {
        $pattern = '^' + $diskNumber.ToString($Invariant) + '(?:[ \t]|$)'
        $query = @{ClassName = 'Win32_PerfRawData_PerfDisk_PhysicalDisk'; Property = @('Name') + $names; OperationTimeoutSec = 5}
        $rows = @(Get-CimInstance @query | Where-Object { [string]$_.Name -cmatch $pattern })
    } catch {
        return [ordered]@{status = 'unavailable'; disk_number = $diskNumber; reason = 'physical_disk_query_failed'}
    }
    if ($rows.Count -ne 1) {
        return [ordered]@{status = 'unavailable'; disk_number = $diskNumber; reason = 'physical_counter_mapping_not_unique'}
    }
    $state = Read-RawCounters $rows[0] $names
    $state['disk_number'] = $diskNumber
    return $state
}

function Read-SystemScheduling {
    $names = @('Timestamp_PerfTime','Frequency_PerfTime','ProcessorQueueLength','ContextSwitchesPersec','SystemCallsPersec')
    try {
        $rows = @(Get-CimInstance -ClassName Win32_PerfRawData_PerfOS_System -Property $names -OperationTimeoutSec 5)
        if ($rows.Count -eq 1) { return (Read-RawCounters $rows[0] $names) }
    } catch {
        return [ordered]@{status = 'unavailable'; reason = 'system_counters_query_failed'}
    }
    [ordered]@{status = 'unavailable'; reason = 'system_counter_not_unique'}
}

function Read-ProcessorScheduling {
    $names = @('Timestamp_PerfTime','Frequency_PerfTime','Timestamp_Sys100NS','Frequency_Sys100NS',
        'PercentProcessorTime','PercentPrivilegedTime','PercentInterruptTime','PercentDPCTime',
        'InterruptsPersec','DPCsQueuedPersec')
    try {
        $query = @{ClassName = 'Win32_PerfRawData_PerfOS_Processor'; Property = @('Name') + $names; Filter = "Name='_Total'"; OperationTimeoutSec = 5}
        $rows = @(Get-CimInstance @query)
        if ($rows.Count -eq 1) { return (Read-RawCounters $rows[0] $names) }
    } catch {
        return [ordered]@{status = 'unavailable'; reason = 'processor_counters_query_failed'}
    }
    [ordered]@{status = 'unavailable'; reason = 'processor_total_not_unique'}
}

function Read-DockerVMProcesses {
    $allowlist = @('vmmemwsl','vmmem','wslhost','wslservice','com.docker.backend','com.docker.proxy','docker desktop','dockerd')
    $names = @('ElapsedTime','Timestamp_PerfTime','Frequency_PerfTime','Timestamp_Sys100NS','Frequency_Sys100NS',
        'PercentProcessorTime','PercentUserTime','PercentPrivilegedTime','IOReadBytesPersec','IOWriteBytesPersec',
        'IOReadOperationsPersec','IOWriteOperationsPersec','PageFaultsPersec','WorkingSet','ThreadCount')
    $processCounters = @()
    try {
        $clauses = foreach ($name in $allowlist) { "Name='$name' OR Name LIKE '$name#%'" }
        $query = @{ClassName = 'Win32_PerfRawData_PerfProc_Process'; Property = @('Name','IDProcess') + $names; Filter = ($clauses -join ' OR '); OperationTimeoutSec = 5}
        $rows = @(Get-CimInstance @query)
        foreach ($row in $rows) {
            $name = ([string]$row.Name).ToLowerInvariant() -replace '#[0-9]+$',''
            $processId = [uint32]0
            if ($name -cin $allowlist -and [uint32]::TryParse([string]$row.IDProcess, [ref]$processId) -and $processId -gt 0) {
                $state = Read-RawCounters $row $names
                $state['name'] = $name
                $state['process_id'] = $processId
                $processCounters += $state
            }
        }
    } catch {
        return [ordered]@{status = 'unavailable'; reason = 'process_counters_query_failed'; processes = @()}
    }
    if ($processCounters.Count -eq 0) {
        return [ordered]@{status = 'unavailable'; reason = 'allowlisted_processes_absent'; processes = @()}
    }
    [ordered]@{status = 'ok'; processes = @($processCounters | Sort-Object { $_.name }, { $_.process_id })}
}

function Read-BootMarker {
    try {
        $rows = @(Get-CimInstance -ClassName Win32_OperatingSystem -Property LastBootUpTime -OperationTimeoutSec 5)
        if ($rows.Count -eq 1 -and $rows[0].LastBootUpTime -is [datetime]) {
            return [ordered]@{status = 'ok'; utc = $rows[0].LastBootUpTime.ToUniversalTime().ToString('o', $Invariant)}
        }
    } catch {
        return [ordered]@{status = 'unavailable'; reason = 'boot_marker_query_failed'}
    }
    [ordered]@{status = 'unavailable'; reason = 'boot_marker_missing'}
}

function Read-NativeProcessorTotal {
    try {
        Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;

public static class MantisNativeProcessorCounters {
    [StructLayout(LayoutKind.Sequential)]
    private struct FileTime {
        public uint Low;
        public uint High;
        public ulong Value { get { return ((ulong)High << 32) | Low; } }
    }

    [DllImport("kernel32.dll")]
    private static extern ushort GetActiveProcessorGroupCount();

    [DllImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static extern bool GetSystemTimes(out FileTime idle, out FileTime kernel, out FileTime user);

    public static ulong[] Read() {
        // On multiple groups, GetSystemTimes only describes the caller's group.
        if (GetActiveProcessorGroupCount() != 1) return new ulong[0];
        FileTime idle, kernel, user;
        if (!GetSystemTimes(out idle, out kernel, out user)) return new ulong[0];
        return new ulong[] {idle.Value, kernel.Value, user.Value};
    }
}
'@ -ErrorAction Stop
        $before = [DateTime]::UtcNow.ToString('o', $Invariant)
        $values = [MantisNativeProcessorCounters]::Read()
        $after = [DateTime]::UtcNow.ToString('o', $Invariant)
        if ($values.Count -ne 3) {
            return [ordered]@{status='unavailable';reason='native_times_or_processor_group_unavailable'}
        }
        return [ordered]@{
            status='ok';source='get_system_times';processor_groups=1;
            observed_start_utc=$before;observed_end_utc=$after;
            raw=[ordered]@{
                Idle100NS=$values[0].ToString($Invariant);
                Kernel100NS=$values[1].ToString($Invariant);
                User100NS=$values[2].ToString($Invariant)
            }
        }
    } catch {
        return [ordered]@{status='unavailable';reason='native_times_query_failed'}
    }
}

$started = [datetime]::UtcNow.ToString('o', $Invariant)
$boot = Read-BootMarker
if ($NativeCpuOnly) {
    $native = Read-NativeProcessorTotal
    [ordered]@{
        schema='mantis_windows_host_counters_v1';scope='diagnostic_only';drive_letter='H';
        observed_start_utc=$started;observed_end_utc=[DateTime]::UtcNow.ToString('o', $Invariant);
        boot=$boot;native_processor_total=$native;
        physical_disk=[ordered]@{status='unavailable';reason='native_cpu_only'};
        system=[ordered]@{status='unavailable';reason='native_cpu_only'};
        processor_total=[ordered]@{status='unavailable';reason='native_cpu_only'};
        vm_processes=[ordered]@{status='unavailable';reason='native_cpu_only';processes=@()}
    } | ConvertTo-Json -Depth 7 -Compress
    return
}

$disk = Read-PhysicalDiskCounters 'H'
$system = Read-SystemScheduling
$processor = Read-ProcessorScheduling
$processes = Read-DockerVMProcesses
[ordered]@{
    schema = 'mantis_windows_host_counters_v1'
    scope = 'diagnostic_only'
    drive_letter = 'H'
    observed_start_utc = $started
    observed_end_utc = [datetime]::UtcNow.ToString('o', $Invariant)
    boot = $boot
    physical_disk = $disk
    system = $system
    processor_total = $processor
    vm_processes = $processes
} | ConvertTo-Json -Depth 7 -Compress
