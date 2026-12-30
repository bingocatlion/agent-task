# SPDX-License-Identifier: GPL-3.0-only
<#
.SYNOPSIS
Audit and optionally remove the exact stopped Windows RF3 acceptance fixture.
.DESCRIPTION
EvidenceDirectory contains the phase snapshots, probe receipts, cleanup.json,
and capacity/{terminal.json,raw/round-N[-warm].{capacity,settlement}.json}.
ScyllaDB phases also require their raw .ring.txt files. Compose files and both
release archives must remain staged under FixtureRoot. Review the read-only
plan, then rerun with -Apply and the printed -PlanSha256. This tool records
resource removal and absence. The release verifier owns the release decision.
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory=$true)][ValidatePattern('^rf3-[0-9a-f]{8}-[0-9]+$')][string]$Owner,
    [Parameter(Mandatory=$true)][ValidateSet('mongodb','scylladb')][string]$Backend,
    [Parameter(Mandatory=$true)][string]$FixtureRoot,
    [Parameter(Mandatory=$true)][string]$ComposeFile,
    [Parameter(Mandatory=$true)][string]$RuntimeComposeFile,
    [Parameter(Mandatory=$true)][string]$EvidenceDirectory,
    [Parameter(Mandatory=$true)][string]$OutputDirectory,
    [Parameter(Mandatory=$true)][string]$ExpectedEngineId,
    [ValidatePattern('^[A-Za-z0-9][A-Za-z0-9_.-]*$')][string]$DockerContext = 'desktop-linux',
    [switch]$Apply,
    [ValidatePattern('^[0-9a-f]{64}$')][string]$PlanSha256
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
$utf8 = [Text.UTF8Encoding]::new($false)
$ownerLabel = 'mantis.acceptance.owner'
$suffix = if ($Backend -ceq 'mongodb') { 'mongo' } else { 'scylla' }
$project = "mantis-$Owner-$suffix"
$dataMount = if ($Backend -ceq 'mongodb') { '/data/db' } else { '/var/lib/scylla' }
$pinnedEndpoint = ''

function Require([bool]$Condition, [string]$Message) {
    if (-not $Condition) { throw $Message }
}

function Safe-Path([string]$Path, [string]$Within = '') {
    Require ($Path -match '^[A-Za-z]:[\\/]') 'Expected an absolute local-drive path.'
    $item = Get-Item -LiteralPath $Path -Force
    Require ($item.PSProvider.Name -ceq 'FileSystem') 'Expected a filesystem path.'
    $full = $item.FullName
    if ($Within) { Require ($full.StartsWith($Within + '\', [StringComparison]::OrdinalIgnoreCase)) 'A path escaped the fixture root.' }
    for ($node = $item; $null -ne $node; ) {
        Require (-not ($node.Attributes -band [IO.FileAttributes]::ReparsePoint)) 'A fixture path crosses a reparse point.'
        $node = if ($node -is [IO.DirectoryInfo]) { $node.Parent } else { $node.Directory }
    }
    return $full
}

function Read-Json([string]$Path) { return ([IO.File]::ReadAllText($Path) | ConvertFrom-Json) }
function Hash([string]$Path) { return (Get-FileHash -LiteralPath $Path -Algorithm SHA256).Hash.ToLowerInvariant() }
function JSON-Line($Object) { return (($Object | ConvertTo-Json -Compress -Depth 16) + "`n") }

function Write-NewJson([string]$Path, $Object) {
    $file = [IO.File]::Open($Path, [IO.FileMode]::CreateNew)
    try {
        $bytes = $utf8.GetBytes((JSON-Line $Object))
        $file.Write($bytes, 0, $bytes.Length)
        $file.Flush($true)
    } finally { $file.Dispose() }
}

function Docker([string[]]$Arguments) {
    $selector = if ($pinnedEndpoint) { @('--host', $pinnedEndpoint) } else { @('--context', $DockerContext) }
    $lines = @(& docker.exe @selector @Arguments 2>$null)
    if ($LASTEXITCODE -ne 0) { throw ('Docker {0} failed (exit {1}).' -f $Arguments[0], $LASTEXITCODE) }
    return $lines
}

function Inspect([string]$Kind, [string]$Id) {
    try {
        return ((@(Docker @($Kind,'inspect','--format','{{json .}}',$Id)) -join "`n") | ConvertFrom-Json)
    } catch {
        throw "Could not inspect the exact Docker $Kind."
    }
}

function Same-Set($Actual, $Expected) {
    $a = @($Actual | Sort-Object)
    $b = @($Expected | Sort-Object)
    return $a.Count -eq $b.Count -and ($a -join "`n") -ceq ($b -join "`n")
}

function Fields($Value) { if ($null -ne $Value) { $Value.PSObject.Properties } }

function Owner-Inventory {
    $filter = "label=$ownerLabel=$project"
    return [ordered]@{
        containers = @(Docker @('container','ls','--all','--no-trunc','--quiet','--filter',$filter))
        volumes = @(Docker @('volume','ls','--format','{{.Name}}','--filter',$filter))
        networks = @(Docker @('network','ls','--no-trunc','--format','{{.ID}}','--filter',$filter))
    }
}

function Read-EngineId {
    $lines = @(Docker @('info','--format','{{.ID}}|{{.OSType}}|{{.Architecture}}'))
    Require ($lines.Count -eq 1) 'Docker engine identity was unavailable.'
    $values = $lines[0].Split('|')
    Require ($values.Count -eq 3 -and $values[0] -ceq $ExpectedEngineId -and $values[1] -ceq 'linux' -and
        $values[2] -cin @('amd64','x86_64')) 'Docker engine differs from the captured Windows fixture.'
    return $values[0]
}

function Declared-Volume($Manifest, [string]$Service, [string]$Destination) {
    $serviceConfig = $Manifest.services.PSObject.Properties[$Service].Value
    Require ($serviceConfig.labels.$ownerLabel -ceq $project) 'Compose service ownership differs.'
    $sources = @(foreach ($mount in $serviceConfig.volumes) {
        if ($mount -is [string]) {
            $pieces = $mount.Split(':')
            if ($pieces.Count -ge 2 -and $pieces[1] -ceq $Destination) { $pieces[0] }
        } elseif ($mount.type -ceq 'volume' -and $mount.target -ceq $Destination) { $mount.source }
    })
    Require ($sources.Count -eq 1 -and $sources[0] -cmatch '^[a-z0-9][a-z0-9_-]*$') 'A Compose service lacks one exact volume declaration.'
    $declaration = $Manifest.volumes.PSObject.Properties[$sources[0]].Value
    Require ($declaration.labels.$ownerLabel -ceq $project -and -not $declaration.external -and
        -not $declaration.name) 'A Compose volume is outside the fixture scope.'
    return "$($project)_$($sources[0])"
}

function Read-Volume([string]$Name) {
    $volume = Inspect 'volume' $Name
    Require ($volume.Name -ceq $Name -and $volume.Driver -ceq 'local' -and $volume.CreatedAt -and
        $volume.Labels.$ownerLabel -ceq $project -and $volume.Labels.'com.docker.compose.project' -ceq $project -and
        @(Fields $volume.Options).Count -eq 0) 'A named volume is not the original owned local volume.'
    return [ordered]@{ name = $Name; created_at = [string]$volume.CreatedAt }
}

function Read-StoppedContainer([string]$Id, [string]$Service, [string]$NetworkId, [string]$Mount) {
    Require ($Id -cmatch '^[0-9a-f]{64}$') 'Expected a full container ID.'
    $container = Inspect 'container' $Id
    Require ($container.Id -ceq $Id -and $container.Name -ceq "/$project-$Service-1" -and
        $container.Config.Labels.$ownerLabel -ceq $project -and
        $container.Config.Labels.'com.docker.compose.project' -ceq $project -and
        $container.Config.Labels.'com.docker.compose.service' -ceq $Service) 'A container differs from the captured fixture.'
    Require ($container.State.Running -is [bool] -and -not $container.State.Running -and
        $container.State.Status -ceq 'exited' -and $container.State.Pid -eq 0 -and
        $container.HostConfig.RestartPolicy.Name -ceq 'no') 'Every original fixture container must already be stopped.'
    $networks = @(Fields $container.NetworkSettings.Networks)
    Require ($networks.Count -eq 1 -and $networks[0].Value.NetworkID -ceq $NetworkId -and
        @(Fields $container.HostConfig.PortBindings).Count -eq 0) 'A container is outside its original internal network.'
    $named = @($container.Mounts | Where-Object { $_.Type -ceq 'volume' -and $_.Destination -ceq $Mount })
    Require ($named.Count -eq 1 -and $named[0].Name) 'An original container lost its named volume.'
    $other = @($container.Mounts | Where-Object { $_.Type -ceq 'volume' -and $_.Destination -cne $Mount } |
        Sort-Object Destination | ForEach-Object { [ordered]@{ name = $_.Name; destination = $_.Destination } })
    return [ordered]@{
        container_id = $Id; service = $Service; started_at = [string]$container.State.StartedAt
        volume = $named[0].Name; preserved_other_volumes = $other
    }
}

function Read-Network([string]$NetworkId, $ContainerIds) {
    Require ($NetworkId -cmatch '^[0-9a-f]{64}$') 'Expected a full network ID.'
    $network = Inspect 'network' $NetworkId
    Require ($network.Id -ceq $NetworkId -and $network.Name -ceq "$($project)_rf3" -and
        $network.Internal -is [bool] -and $network.Internal -and $network.Driver -ceq 'bridge' -and
        $network.Labels.$ownerLabel -ceq $project -and $network.Labels.'com.docker.compose.project' -ceq $project) 'The network is not the original owned internal bridge.'
    foreach ($endpoint in @(Fields $network.Containers)) {
        Require ($endpoint.Name -cin $ContainerIds) 'The fixture network has a foreign endpoint.'
    }
    foreach ($attachedContainerId in @(Docker @('container','ls','--all','--no-trunc','--quiet','--filter',"network=$NetworkId"))) {
        Require ($attachedContainerId -cin $ContainerIds) 'The fixture network is used by a foreign container.'
    }
    return [ordered]@{ id = $NetworkId; name = $network.Name; internal = $true }
}

Require ($env:OS -ceq 'Windows_NT') 'Run this only on the captured Windows Docker Desktop host.'
Require ([bool]$Apply -eq [bool]$PlanSha256) 'Applying requires both -Apply and the reviewed -PlanSha256.'
Require (-not $env:DOCKER_HOST -and -not $env:DOCKER_CONTEXT) 'Clear Docker endpoint overrides before using the explicit context.'
$endpoint = @(Docker @('context','inspect','--format','{{.Endpoints.docker.Host}}',$DockerContext))
Require ($endpoint.Count -eq 1 -and $endpoint[0] -cmatch '^npipe:/{4}\./pipe/(dockerDesktopLinuxEngine|docker_engine)$') 'The context does not name a local Docker Desktop named pipe.'
$pinnedEndpoint = $endpoint[0]
$engineId = Read-EngineId
$root = Safe-Path $FixtureRoot
Require ([IO.Path]::GetFileName($root) -ceq $Owner -and -not $root.StartsWith('C:', [StringComparison]::OrdinalIgnoreCase)) 'FixtureRoot does not identify the requested non-system-drive fixture.'
$marker = Safe-Path (Join-Path $root 'fixture-owner') $root
Require ([IO.File]::ReadAllText($marker).Trim() -ceq $Owner) 'Fixture owner marker differs.'
$basePath = Safe-Path $ComposeFile $root
$overlayPath = Safe-Path $RuntimeComposeFile $root
$evidence = Safe-Path $EvidenceDirectory $root
$output = Safe-Path $OutputDirectory $root
$planPath = Join-Path $output 'docker-cleanup-plan.json'
$receiptPath = Join-Path $output 'docker-cleanup-raw.json'
$attemptPath = Join-Path $output 'docker-cleanup-attempt.jsonl'
Require (-not (Test-Path -LiteralPath $receiptPath) -and -not (Test-Path -LiteralPath $attemptPath)) 'A cleanup attempt or receipt already exists. Review it first.'
if ($Apply) {
    $null = Safe-Path $planPath $root
    Require ((Hash $planPath) -ceq $PlanSha256.ToLowerInvariant()) 'The reviewed cleanup plan hash differs.'
} else {
    Require (-not (Test-Path -LiteralPath $planPath)) 'A cleanup plan already exists. Use a new output directory for another audit.'
}

$base = Read-Json $basePath
$overlay = Read-Json $overlayPath
Require ($base.name -ceq $project -and $base.networks.rf3.internal -is [bool] -and
    $base.networks.rf3.internal -and $base.networks.rf3.labels.$ownerLabel -ceq $project) 'Compose does not name the owned internal network.'
$files = [ordered]@{ 'fixture-owner' = $marker; 'compose.json' = $basePath; 'runtime-compose.json' = $overlayPath }
foreach ($archive in @('control.tar.zst','candidate.tar.zst')) {
    $bind = @($overlay.services.runtime.volumes | Where-Object { $_.type -ceq 'bind' -and $_.target -ceq "/release-archives/$archive" })
    Require ($bind.Count -eq 1 -and $bind[0].read_only -is [bool] -and $bind[0].read_only) 'An original read-only release archive binding is missing.'
    $archiveSource = [string]$bind[0].source
    if (-not [IO.Path]::IsPathRooted($archiveSource)) { $archiveSource = Join-Path (Split-Path -Parent $basePath) $archiveSource }
    $archivePath = [IO.Path]::GetFullPath($archiveSource)
    $files[$archive] = Safe-Path $archivePath $root
}
foreach ($phase in @('before','degraded','quorum-lost','recovered')) {
    $files["$phase.json"] = Safe-Path (Join-Path $evidence "$phase.json") $root
    if ($phase -cne 'before') { $files["probe-$phase.json"] = Safe-Path (Join-Path $evidence "probe-$phase.json") $root }
    if ($Backend -ceq 'scylladb') { $files["$phase.ring.txt"] = Safe-Path (Join-Path $evidence "$phase.ring.txt") $root }
}
$files['cleanup.json'] = Safe-Path (Join-Path $evidence 'cleanup.json') $root
$files['capacity/terminal.json'] = Safe-Path (Join-Path $evidence 'capacity\terminal.json') $root
foreach ($round in 1..4) {
    foreach ($trial in @("round-$round","round-$round-warm")) {
        foreach ($kind in @('capacity','settlement')) {
            $key = "capacity/raw/$trial.$kind.json"
            $files[$key] = Safe-Path (Join-Path $evidence $key) $root
        }
    }
}
$inputs = [ordered]@{}
foreach ($key in $files.Keys) { $inputs[$key] = Hash $files[$key] }

$before = Read-Json $files['before.json']
Require ($before.runner.instance_id -and $before.runner.started_at -and $before.runner.container_id -cmatch '^[0-9a-f]{64}$' -and
    $before.writer.container_id -ceq $before.runner.container_id -and $before.writer.process_id -gt 0 -and
    $before.writer.started_at) 'The original native Runner and Writer identities are incomplete.'
$databaseIds = @($before.members.container_id)
$databaseVolumes = @($before.members.volume)
Require ($databaseIds.Count -eq 3 -and @($databaseIds | Sort-Object -Unique).Count -eq 3 -and
    @($databaseVolumes | Sort-Object -Unique).Count -eq 3 -and $before.runner.container_id -cnotin $databaseIds -and
    @($before.members.database_member_id | Sort-Object -Unique).Count -eq 3) 'Original database identities are not distinct.'
$networkId = $before.members[0].network_id
$availability = [ordered]@{ before = 3; degraded = 2; 'quorum-lost' = 1; recovered = 3 }
foreach ($phase in $availability.Keys) {
    $snapshot = Read-Json $files["$phase.json"]
    Require ((Same-Set $snapshot.members.container_id $databaseIds) -and
        $snapshot.runner.container_id -ceq $before.runner.container_id -and
        $snapshot.runner.instance_id -ceq $before.runner.instance_id -and
        $snapshot.runner.started_at -ceq $before.runner.started_at -and
        $snapshot.writer.container_id -ceq $before.writer.container_id -and
        $snapshot.writer.process_id -eq $before.writer.process_id -and
        $snapshot.writer.started_at -ceq $before.writer.started_at) 'A replica, Writer or native Runner changed during recovery.'
    foreach ($member in $snapshot.members) {
        $original = @($before.members | Where-Object { $_.container_id -ceq $member.container_id })[0]
        Require ($member.container_id -cmatch '^[0-9a-f]{64}$' -and $member.owner -ceq $project -and
            $member.network_id -ceq $networkId -and $member.volume -ceq $original.volume -and
            $member.database_member_id -and $member.database_member_id -ceq $original.database_member_id -and
            $member.running -is [bool] -and @($member.published_ports).Count -eq 0) 'Recovery changed a member binding or owner.'
    }
    Require (@($snapshot.members | Where-Object running).Count -eq $availability[$phase]) 'The preserved phase availability is incomplete.'
    if ($phase -cne 'before') {
        $probe = Read-Json $files["probe-$phase.json"]
        Require ($probe.phase -ceq $phase -and $probe.status -ceq 'passed' -and @($probe.errors).Count -eq 0 -and
            $probe.target.backend -ceq $Backend -and $probe.fixture.runner_id -ceq $before.runner.instance_id) 'A raw recovery probe is incomplete or refers to another fixture.'
        Require (@($probe.prior_workloads).Count -eq 4) 'A recovery probe does not cover all four measured rounds.'
        foreach ($round in 1..4) {
            $prior = $probe.prior_workloads[$round - 1]
            Require ($prior.runs -eq 100 -and $prior.concurrency -eq 20 -and
                $prior.sha256 -ceq $inputs["capacity/raw/round-$round.capacity.json"]) 'A recovery probe refers to a different measured workload.'
        }
        if ($phase -ceq 'recovered') {
            Require ($probe.degraded_receipt_sha256 -ceq $inputs['probe-degraded.json'] -and
                $probe.failure_receipt_sha256 -ceq $inputs['probe-quorum-lost.json']) 'The recovery result does not bind the original fault receipts.'
        }
    }
}
$terminal = Read-Json $files['capacity/terminal.json']
Require ($terminal.job -ceq $project -and $terminal.comparison_complete -is [bool] -and $terminal.comparison_complete -and
    $terminal.same_runner_state_last_checked -is [bool] -and $terminal.same_runner_state_last_checked -and
    $terminal.measured_original_runs_settled -eq 400 -and $terminal.warmup_original_runs_settled -eq 24 -and
    ($terminal.rounds.variant -join ',') -ceq 'A,B,B,A') 'The complete original four-round evidence was not preserved.'
foreach ($round in 1..4) {
    $record = $terminal.rounds[$round - 1]
    Require ($record.label -ceq "round-$round" -and $record.original_runs_settled -eq 100 -and
        $record.capacity_sha256 -ceq $inputs["capacity/raw/round-$round.capacity.json"] -and
        $record.settlement_sha256 -ceq $inputs["capacity/raw/round-$round.settlement.json"]) 'An archived round differs from its original driver receipt.'
}
$shutdown = Read-Json $files['cleanup.json']
Require ($shutdown.credentialRevoked -is [bool] -and $shutdown.credentialRevoked -and
    $shutdown.runnerExit -ceq 'exited (0)') 'The original native Runner exit and credential revocation are required.'

$members = @(foreach ($index in 1..3) {
    $service = "$suffix$index"
    $name = Declared-Volume $base $service $dataMount
    $member = @($before.members | Where-Object { $_.volume -ceq $name })
    Require ($member.Count -eq 1) 'The originally measured volume is absent from the preserved Compose manifest.'
    $checked = Read-StoppedContainer $member[0].container_id $service $networkId $dataMount
    Require ($checked.volume -ceq $name) 'The stopped database container changed its volume.'
    $checked['volume_receipt'] = Read-Volume $name
    $checked
})
$runtime = Read-StoppedContainer $before.runner.container_id 'runtime' $networkId '/fixture'
Require ($runtime.started_at -ceq [string]$before.runner.started_at -and $runtime.volume -cnotin $databaseVolumes -and
    $runtime.volume -ceq (Declared-Volume $overlay 'runtime' '/fixture')) 'The stopped runtime changed since recovery.'
$runtime['volume_receipt'] = Read-Volume $runtime.volume
$containerIds = @($databaseIds + $runtime.container_id)
$volumeNames = @($databaseVolumes + $runtime.volume)
$network = Read-Network $networkId $containerIds
$inventory = Owner-Inventory
Require ((Same-Set $inventory.containers $containerIds) -and (Same-Set $inventory.volumes $volumeNames) -and
    (Same-Set $inventory.networks @($networkId))) 'The fixture label matches an extra or missing Docker resource.'
foreach ($name in $volumeNames) {
    foreach ($id in @(Docker @('container','ls','--all','--no-trunc','--quiet','--filter',"volume=$name"))) {
        Require ($id -cin $containerIds) 'A fixture volume is mounted in a foreign container.'
    }
}

# Compare preserved host evidence against the stopped original runtime. No
# working state, environment credentials or controller files are copied.
$sourcePaths = [ordered]@{ 'cleanup.json' = '/fixture/fixture/cleanup.json' }
foreach ($phase in @('degraded','quorum-lost','recovered')) { $sourcePaths["probe-$phase.json"] = "/fixture/$phase.json" }
foreach ($key in $inputs.Keys) {
    if ($key.StartsWith('capacity/', [StringComparison]::Ordinal)) { $sourcePaths[$key] = '/fixture/abba/' + $key.Substring(9) }
}
$temporary = [IO.Path]::GetTempFileName()
try {
    foreach ($key in $sourcePaths.Keys) {
        $null = Docker @('cp', ($runtime.container_id + ':' + $sourcePaths[$key]), $temporary)
        Require ((Hash $temporary) -ceq $inputs[$key]) 'A preserved receipt differs from the stopped original runtime.'
    }
} finally { [IO.File]::Delete($temporary) }

$unproven = @(foreach ($container in @($runtime) + $members) {
    foreach ($mount in $container.preserved_other_volumes) {
        [ordered]@{ container_id = $container.container_id; name = $mount.name; destination = $mount.destination }
    }
})
$plan = [ordered]@{
    format = 'mantis-windows-rf3-docker-cleanup-plan-v1'; backend = $Backend; fixture_owner = $project
    fixture_root = $root; docker_context = $DockerContext; docker_endpoint = $pinnedEndpoint
    docker_engine_id = $engineId; inputs_sha256 = $inputs
    database = $members; runtime = $runtime; network = $network; unproven_observed_mounts = $unproven
}
if (-not $Apply) {
    Write-NewJson $planPath $plan
    Write-Output ('cleanup_plan_sha256=' + (Hash $planPath))
    return
}

Require ([IO.File]::ReadAllText($planPath) -ceq (JSON-Line $plan) -and
    (Hash $planPath) -ceq $PlanSha256.ToLowerInvariant()) 'The evidence or live bindings changed since the plan was reviewed.'
$null = Read-EngineId

$journal = [IO.File]::Open($attemptPath, [IO.FileMode]::CreateNew)
function Record([string]$Action, [string]$Identity, [string]$Status) {
    $event = [ordered]@{ utc = [DateTimeOffset]::UtcNow.ToString('o'); action = $Action; identity = $Identity; status = $Status }
    $line = $utf8.GetBytes((JSON-Line $event))
    $journal.Write($line, 0, $line.Length)
    $journal.Flush($true)
}
try {
    Record 'apply_reviewed_plan' $PlanSha256 'started'
    foreach ($container in @($runtime) + $members) {
        $destination = if ($container.service -ceq 'runtime') { '/fixture' } else { $dataMount }
        $live = Read-StoppedContainer $container.container_id $container.service $networkId $destination
        Require ($live.volume -ceq $container.volume -and $live.started_at -ceq $container.started_at) 'A container changed after inspection.'
        Record 'remove_container' $container.container_id 'started'
        $null = Docker @('container','rm',$container.container_id)
        Record 'remove_container' $container.container_id 'succeeded'
    }
    foreach ($container in $members + @($runtime)) {
        $live = Read-Volume $container.volume
        Require ($live.created_at -ceq $container.volume_receipt.created_at -and
            @(Docker @('container','ls','--all','--no-trunc','--quiet','--filter',"volume=$($container.volume)")).Count -eq 0) 'A volume changed or remains attached.'
        Record 'remove_volume' $container.volume 'started'
        $null = Docker @('volume','rm',$container.volume)
        Record 'remove_volume' $container.volume 'succeeded'
    }
    $null = Read-Network $networkId @()
    Record 'remove_network' $networkId 'started'
    $null = Docker @('network','rm',$networkId)
    Record 'remove_network' $networkId 'succeeded'

    $null = Read-EngineId
    $after = [ordered]@{
        containers = @(Docker @('container','ls','--all','--no-trunc','--quiet') | Where-Object { $_ -cin $containerIds })
        volumes = @(Docker @('volume','ls','--format','{{.Name}}') | Where-Object { $_ -cin $volumeNames })
        networks = @(Docker @('network','ls','--no-trunc','--format','{{.ID}}') | Where-Object { $_ -ceq $networkId })
    }
    $ownedAfter = Owner-Inventory
    Require ($after.containers.Count -eq 0 -and $after.volumes.Count -eq 0 -and $after.networks.Count -eq 0 -and
        $ownedAfter.containers.Count -eq 0 -and $ownedAfter.volumes.Count -eq 0 -and $ownedAfter.networks.Count -eq 0) 'The selected Docker resources did not disappear.'
    foreach ($key in $files.Keys) { Require ((Hash $files[$key]) -ceq $inputs[$key]) 'A preserved input changed during cleanup.' }
    Record 'check_absence' $project 'succeeded'
    $receipt = [ordered]@{
        format = 'mantis-windows-rf3-docker-cleanup-raw-v1'; backend = $Backend; fixture_owner = $project
        docker_engine_id = $engineId; plan_sha256 = $PlanSha256.ToLowerInvariant(); inputs_sha256 = $inputs
        removed_containers = $databaseIds; removed_volumes = $databaseVolumes; removed_network_id = $networkId
        checked_absent = $true; after_inventory = $after; after_owner_inventory = $ownedAfter
        runtime_cleanup = [ordered]@{ removed_container_id = $runtime.container_id; removed_volume = $runtime.volume; checked_absent = $true }
        unproven_observed_mounts = $unproven
    }
    Write-NewJson $receiptPath $receipt
    Write-Output ('docker_cleanup_raw_sha256=' + (Hash $receiptPath))
} finally { $journal.Dispose() }
