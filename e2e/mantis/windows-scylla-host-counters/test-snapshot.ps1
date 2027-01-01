$ErrorActionPreference = 'Stop'
$scriptPath = Join-Path $PSScriptRoot 'snapshot.ps1'
$tokens = $null
$errors = $null
$ast = [System.Management.Automation.Language.Parser]::ParseFile($scriptPath, [ref]$tokens, [ref]$errors)
if ($errors.Count -ne 0) { throw "Snapshot parse error at line $($errors[0].Extent.StartLineNumber): $($errors[0].Message)" }
$allowlist = @('Read-RawCounters','Read-PhysicalDiskCounters','Read-SystemScheduling','Read-ProcessorScheduling',
              'Read-DockerVMProcesses','Read-BootMarker','Get-Partition','Get-CimInstance','Where-Object',
              'Sort-Object','ConvertTo-Json','Read-NativeProcessorTotal','Add-Type')
$commands = $ast.FindAll({
    param($node)
    $node -is [System.Management.Automation.Language.CommandAst]
}, $true)
foreach ($command in $commands) {
    if ($command.GetCommandName() -cnotin $allowlist) { throw 'Unexpected command in the read-only collector.' }
    if ($command.GetCommandName() -ceq 'Add-Type') {
        $source = $command.CommandElements[2].Value
        if ($command.CommandElements[1].ParameterName -cne 'TypeDefinition' -or
            $source -isnot [string] -or $source -cnotmatch 'extern bool GetSystemTimes' -or
            $source -cnotmatch 'extern ushort GetActiveProcessorGroupCount' -or
            [regex]::Matches($source, '\[DllImport\("kernel32\.dll"').Count -ne 2 -or
            [regex]::Matches($source, '\[DllImport\(').Count -ne 2) {
            throw 'Unexpected native calls in the read-only CPU collector.'
        }
    }
}

$fixtureState = @{mode = 'normal'}
function Get-Partition {
    [CmdletBinding()]
    param([string]$DriveLetter)
    if ($DriveLetter -cne 'H') { throw 'Unexpected volume lookup.' }
    [pscustomobject]@{DiskNumber = 7; AccessPaths = 'PRIVATE-PATH-MARKER'}
    if ($fixtureState.mode -eq 'ambiguous') { [pscustomobject]@{DiskNumber = 8} }
}

function Get-CimInstance {
    [CmdletBinding()]
    param([string]$ClassName, [string[]]$Property, [string]$Filter, [int]$OperationTimeoutSec)
    if ($OperationTimeoutSec -ne 5) { throw 'Unbounded test query.' }
    switch -CaseSensitive ($ClassName) {
        'Win32_OperatingSystem' {
            [pscustomobject]@{LastBootUpTime = [datetime]'2027-01-01T00:00:00Z'}
        }
        'Win32_PerfRawData_PerfDisk_PhysicalDisk' {
            [pscustomobject]@{Name = '7 D: H:'; DiskReadsPersec = [uint64]1152921504606846983; Private = 'PRIVATE-PATH-MARKER'}
            [pscustomobject]@{Name = '70 X:'; DiskReadsPersec = [uint64]33}
            [pscustomobject]@{Name = '_Total'; DiskReadsPersec = [uint64]48}
            if ($fixtureState.mode -eq 'disk_alias') { [pscustomobject]@{Name = '7 duplicate'; DiskReadsPersec = [uint64]1} }
        }
        'Win32_PerfRawData_PerfOS_System' {
            [pscustomobject]@{ContextSwitchesPersec = [uint64]387; ProcessorQueueLength = [uint32]4}
        }
        'Win32_PerfRawData_PerfOS_Processor' {
            if ($Filter -cne "Name='_Total'") { throw 'Missing total instance filter.' }
            [pscustomobject]@{Name = '_Total'; InterruptsPersec = [uint64]827}
        }
        'Win32_PerfRawData_PerfProc_Process' {
            if ($Filter -notmatch "vmmemwsl#%") { throw 'Missing bounded process filter.' }
            [pscustomobject]@{Name = 'vmmemWSL#2'; IDProcess = [uint32]3420; ThreadCount = [uint32]183; Path = 'PRIVATE-PATH-MARKER'}
            [pscustomobject]@{Name = 'unrelated-private'; IDProcess = [uint32]524; ThreadCount = [uint32]2}
        }
        default { throw 'Unexpected CIM class query.' }
    }
}

$raw = & $scriptPath
if ($raw -cmatch 'PRIVATE-PATH-MARKER|unrelated-private|7 D: H:|"_Total"') { throw 'Unexpected raw host detail was emitted.' }
$report = $raw | ConvertFrom-Json
if ($report.schema -cne 'mantis_windows_host_counters_v1' -or $report.drive_letter -cne 'H' -or
    $report.physical_disk.disk_number -ne 7 -or $report.physical_disk.status -cne 'partial' -or
    $report.physical_disk.raw.DiskReadsPersec -cne '1152921504606846983' -or
    $report.system.raw.ProcessorQueueLength -cne '4' -or $report.processor_total.raw.InterruptsPersec -cne '827') {
    throw 'Counter allowlist or precision differs.'
}
if (@($report.vm_processes.processes).Count -ne 1 -or $report.vm_processes.processes[0].name -cne 'vmmemwsl') {
    throw 'Unrelated process was emitted or the normalized VM name is missing.'
}

$fixtureState.mode = 'ambiguous'
$report = (& $scriptPath) | ConvertFrom-Json
if ($report.physical_disk.reason -cne 'volume_mapping_not_unique') { throw 'Ambiguous drive mapping must fail closed.' }
$fixtureState.mode = 'disk_alias'
$report = (& $scriptPath) | ConvertFrom-Json
if ($report.physical_disk.reason -cne 'physical_counter_mapping_not_unique') { throw 'Ambiguous physical counter mapping must fail closed.' }
Write-Output 'Native PowerShell parse and no-network mock assertions passed.'
