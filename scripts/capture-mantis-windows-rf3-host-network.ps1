# SPDX-License-Identifier: GPL-3.0-only
<#
.SYNOPSIS
Captures Windows host, Docker Desktop storage, and owned RF3 network evidence.

.DESCRIPTION
Run as the Windows account that owns Docker Desktop, while the fixture network
exists. Supply the exact fixture marker, the engine ID from the verified
Docker probe, and the observed Docker data VHDX path. Optionally pin the
network ID from an earlier phase. The script creates one new backend-specific
host-network JSON file in the existing fixture directory on H:.
#>
param(
    [Parameter(Mandatory=$true)]
    [ValidatePattern('(?-i)^rf3-[0-9a-f]{8}-[0-9]+$')]
    [string]$Owner,

    [Parameter(Mandatory=$true)]
    [ValidateSet('mongodb', 'scylladb')]
    [string]$Backend,

    [Parameter(Mandatory=$true)]
    [ValidatePattern('^[A-Za-z0-9:_-]{1,128}$')]
    [string]$ExpectedEngineId,

    [Parameter(Mandatory=$true)]
    [ValidatePattern('^[A-Za-z]:\\')]
    [string]$DataVhdx,

    [ValidatePattern('(?-i)^[0-9a-f]{64}$')]
    [string]$ExpectedNetworkId
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'

function Get-PlainFile([string]$Path) {
    $item = Get-Item -LiteralPath $Path -Force
    if ($item -isnot [System.IO.FileInfo]) {
        throw 'Expected a regular local file.'
    }
    # Resolve the partition by drive letter only when no component can
    # redirect the file through a junction, symbolic link, or mounted volume.
    if ($item.Attributes -band [System.IO.FileAttributes]::ReparsePoint) {
        throw 'Expected a file without a reparse point.'
    }
    for ($directory = $item.Directory; $null -ne $directory; $directory = $directory.Parent) {
        if ($directory.Attributes -band [System.IO.FileAttributes]::ReparsePoint) {
            throw 'A directory on the evidence path redirects to another location.'
        }
    }
    return $item
}

$Backend = $Backend.ToLowerInvariant()
$prefix = if ($Backend -eq 'mongodb') { 'mongo' } else { 'scylla' }
$fixtureRoot = Join-Path 'H:\MantisAcceptance' $Owner
$marker = Get-PlainFile (Join-Path $fixtureRoot 'fixture-owner')
if ((Get-Content -LiteralPath $marker.FullName -Raw).Trim() -cne $Owner) {
    throw 'Fixture owner marker does not match the declared owner.'
}
$project = "mantis-${Owner}-${prefix}"
$networkName = "${project}_rf3"
$evidencePath = Join-Path $fixtureRoot "${Backend}-host-network.json"

$windows = Get-CimInstance Win32_OperatingSystem
if ($windows.Version -notmatch '^\d+\.\d+\.\d+$' -or $windows.SystemDrive -notmatch '^[A-Za-z]:$') {
    throw 'Windows version or system drive is unavailable.'
}

$docker = (Get-Command docker.exe -CommandType Application | Select-Object -First 1).Source
$endpoint = 'npipe:////./pipe/dockerDesktopLinuxEngine'
$engineJson = & $docker --host $endpoint info --format '[{{json .ID}},{{json .OSType}},{{json .Architecture}}]' 2>$null
if ($LASTEXITCODE -ne 0 -or @($engineJson).Count -ne 1) {
    throw 'The local Docker Desktop Linux engine could not be inspected.'
}
$engineFields = $engineJson | ConvertFrom-Json
if ($engineFields.Count -ne 3 -or $engineFields[0] -cne $ExpectedEngineId -or
    $engineFields[1] -cne 'linux' -or $engineFields[2] -cnotin @('x86_64', 'amd64')) {
    throw 'Docker Desktop engine identity or platform differs from preflight.'
}

$vhd = Get-PlainFile $DataVhdx
$drive = [System.IO.Path]::GetPathRoot($vhd.FullName).TrimEnd('\').ToUpperInvariant()
if ($vhd.Name -ine 'docker_data.vhdx' -or $vhd.Length -le 0 -or
    $drive -eq 'C:' -or $drive -eq $windows.SystemDrive) {
    throw 'Expected the observed Docker data VHDX on a non-system drive outside C:.'
}

# Newer Docker Desktop uses settings-store.json. Older versions used settings.json.
$settingsRoot = Join-Path $env:APPDATA 'Docker'
$settingsPath = Join-Path $settingsRoot 'settings-store.json'
if (-not (Test-Path -LiteralPath $settingsPath -PathType Leaf)) {
    $settingsPath = Join-Path $settingsRoot 'settings.json'
}
$settings = Get-Content -LiteralPath $settingsPath -Raw | ConvertFrom-Json
$storageSettings = @(
    foreach ($name in @('CustomWslDistroDir', 'diskImageLocation', 'dataFolder', 'diskImagePath')) {
        $property = $settings.PSObject.Properties[$name]
        if ($null -eq $property -or [string]::IsNullOrWhiteSpace([string]$property.Value)) {
            continue
        }
        if ($property.Value -isnot [string] -or $property.Value -notmatch '^[A-Za-z]:\\') {
            throw 'Docker Desktop data location is not a local absolute path.'
        }
        $path = [System.IO.Path]::GetFullPath($property.Value)
        $directoryPrefix = $path.TrimEnd('\') + '\'
        $containsVhd = (Test-Path -LiteralPath $path -PathType Container) -and
            $vhd.FullName.StartsWith($directoryPrefix, [StringComparison]::OrdinalIgnoreCase)
        if ($vhd.FullName -ine $path -and -not $containsVhd) {
            throw 'The observed data VHDX does not match Docker Desktop storage settings.'
        }
        [ordered]@{ key = $name; path = $path }
    }
)
if ($storageSettings.Count -eq 0) {
    throw 'Docker Desktop has no explicit data location to bind to the observed VHDX.'
}

$partitions = @(Get-Partition -DriveLetter ($drive.Substring(0, 1)))
if ($partitions.Count -ne 1) {
    throw 'Windows Storage did not identify a single VHDX partition.'
}
$partition = $partitions[0]
$disk = Get-Disk -Number $partition.DiskNumber
$physicalDisks = @(Get-PhysicalDisk)
$uniqueId = ([string]$disk.UniqueId).Trim()
$serial = ([string]$disk.SerialNumber).Trim()
$match = @($physicalDisks | Where-Object { $uniqueId -and ([string]$_.UniqueId).Trim() -eq $uniqueId })
$matchedBy = 'unique_id'
# Storage providers can expose different UniqueId representations. A unique
# serial on the same reported size also identifies the partition's disk.
if ($match.Count -eq 0 -and $serial) {
    $match = @($physicalDisks | Where-Object { ([string]$_.SerialNumber).Trim() -eq $serial })
    $matchedBy = 'serial_number'
}
if ($match.Count -ne 1 -or $match[0].Size -ne $disk.Size -or $match[0].MediaType -ne 'SSD') {
    throw 'Windows Storage did not identify the VHDX partition on a single SSD.'
}

# Project only the four required fields at the Docker CLI boundary.
$networkFormat = '[{{json .Id}},{{json .Name}},{{json .Internal}},{{json (index .Labels `mantis.acceptance.owner`)}}]'
$networkJson = & $docker --host $endpoint network inspect --format $networkFormat $networkName 2>$null
if ($LASTEXITCODE -ne 0 -or @($networkJson).Count -ne 1) {
    throw 'The declared fixture network could not be inspected.'
}
$networkFields = $networkJson | ConvertFrom-Json
if ($networkFields.Count -ne 4 -or $networkFields[0] -cnotmatch '^[0-9a-f]{64}$' -or
    ($ExpectedNetworkId -and $networkFields[0] -cne $ExpectedNetworkId) -or $networkFields[1] -cne $networkName -or
    $networkFields[2] -isnot [bool] -or -not $networkFields[2] -or $networkFields[3] -cne $project) {
    throw 'The existing network does not match the declared fixture identity, label, or isolation.'
}

$receipt = [ordered]@{
    format = 'mantis-windows-rf3-host-network-v1'
    windows_version = $windows.Version
    fixture_owner = $project
    engine = [ordered]@{ id = $engineFields[0]; os = $engineFields[1]; architecture = $engineFields[2] }
    storage = [ordered]@{
        docker_data_vhdx = $vhd.FullName
        drive = $drive
        media_type = 'ssd'
        configured_settings_file = Split-Path -Leaf $settingsPath
        configured_locations = $storageSettings
        disk_number = $disk.Number
        partition_number = $partition.PartitionNumber
        physical_media_type = [string]$match[0].MediaType
        physical_disk_match = $matchedBy
        bus_type = [string]$disk.BusType
    }
    network = [ordered]@{
        id = $networkFields[0]
        name = $networkFields[1]
        internal = $networkFields[2]
        owner = $networkFields[3]
        owner_label = 'mantis.acceptance.owner'
    }
}

$json = ($receipt | ConvertTo-Json -Depth 6) + [Environment]::NewLine
$bytes = [System.Text.Encoding]::UTF8.GetBytes($json)
$file = [System.IO.File]::Open($evidencePath, [System.IO.FileMode]::CreateNew, [System.IO.FileAccess]::Write)
try {
    $file.Write($bytes, 0, $bytes.Length)
} finally {
    $file.Dispose()
}
