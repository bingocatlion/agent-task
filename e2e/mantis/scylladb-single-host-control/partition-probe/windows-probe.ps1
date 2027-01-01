param(
    [Parameter(Mandatory=$true)][string]$AcceptanceRoot,
    [Parameter(Mandatory=$true)][string]$Owner,
    [Parameter(Mandatory=$true)][string]$TemplateOwner,
    [Parameter(Mandatory=$true)][string]$ExpectedEngineID,
    [Parameter(Mandatory=$true)][string]$ExpectedImageID,
    [Parameter(Mandatory=$true)][string]$ProbeSHA256
)
$ErrorActionPreference='Stop'
$ProgressPreference='SilentlyContinue'
if ($Owner -cnotmatch '^rf3-[a-f0-9]{8}-[0-9]+$' -or
    $TemplateOwner -cnotmatch '^rf3-[a-f0-9]{8}-[0-9]+$' -or $Owner -ceq $TemplateOwner -or
    $ExpectedImageID -cnotmatch '^sha256:[a-f0-9]{64}$' -or $ProbeSHA256 -cnotmatch '^[a-f0-9]{64}$') {
    throw 'Invalid ScyllaDB CQL fixture identity.'
}
$root=Join-Path $AcceptanceRoot $Owner
$old=Join-Path $AcceptanceRoot $TemplateOwner
$project="mantis-$Owner-scylla"
$oldProject="mantis-$TemplateOwner-scylla"
$inputs=Join-Path $root 'probe-input'
$binary=Join-Path $root 'partition-probe'
$previousClose=Get-Content -Raw -LiteralPath (Join-Path $old 'scylla-verified-cleanup/docker-cleanup-raw.json') | ConvertFrom-Json
if ((Get-Content -Raw -LiteralPath (Join-Path $root 'fixture-owner')).Trim() -cne $Owner -or
    (Get-Content -Raw -LiteralPath (Join-Path $old 'fixture-owner')).Trim() -cne $TemplateOwner -or
    $previousClose.fixture_owner -cne $oldProject -or !$previousClose.checked_absent -or !$previousClose.runtime_cleanup.checked_absent -or
    (Get-FileHash -Algorithm SHA256 -LiteralPath $binary).Hash.ToLowerInvariant() -cne $ProbeSHA256 -or
    (Test-Path -LiteralPath $inputs)) {
    throw 'Fixture stage or closed source did not verify.'
}
$engine=& docker.exe info --format '{{.ID}}|{{.OSType}}|{{.Architecture}}'
if ($LASTEXITCODE -ne 0 -or $engine -cne "$ExpectedEngineID|linux|x86_64") { throw 'Unexpected Docker engine.' }
$active=& docker.exe ps -q --filter label=mantis.acceptance.owner
if ($LASTEXITCODE -ne 0 -or @($active | Where-Object { $_ }).Count -ne 0) { throw 'An acceptance fixture is already running.' }
$oldStage=Join-Path $old 'scylla-ssd'
$configuration=(Get-Content -Raw -LiteralPath (Join-Path $oldStage 'compose.json')).Replace($TemplateOwner,$Owner) | ConvertFrom-Json
if ($configuration.name -cne $project -or !$configuration.networks.rf3.internal -or
    $configuration.networks.rf3.external -or $configuration.networks.rf3.labels.'mantis.acceptance.owner' -cne $project) {
    throw 'Source compose does not define the owned internal network.'
}
$nodes=@('scylla1','scylla2','scylla3')
$services=[ordered]@{}
$volumes=[ordered]@{}
$addresses=@()
foreach ($name in $nodes) {
    $service=$configuration.services.$name
    $mounts=@(
        "${name}-data:/var/lib/scylla",
        "./seeds/$name.yaml:/etc/scylla/scylla.yaml:ro",
        "./seeds/$name.properties:/etc/scylla/cassandra-rackdc.properties:ro",
        './seeds:/mantis-seeds:ro'
    )
    $image=& docker.exe image inspect $service.image --format '{{.Id}}'
    $command=$service.command -join ' '
    if ($LASTEXITCODE -ne 0 -or $image -cne $ExpectedImageID -or $service.labels.'mantis.acceptance.owner' -cne $project -or
        $service.ports -or $service.privileged -or $service.network_mode -or
        @(Compare-Object -ReferenceObject $mounts -DifferenceObject @($service.volumes)).Count -ne 0 -or
        @($service.networks.PSObject.Properties).Count -ne 1 -or
        $command -cnotmatch '(?:^|\s)--smp(?:=|\s+)1(?:\s|$)' -or
        $command -cnotmatch '(?:^|\s)--memory(?:=|\s+)(?:1G|1024M)(?:\s|$)' -or
        $command -cnotmatch '(?:^|\s)--overprovisioned(?:=|\s+)1(?:\s|$)' -or
        $command -cnotmatch '(?:^|\s)--reactor-backend(?:=|\s+)epoll(?:\s|$)') {
        throw "ScyllaDB template profile differs for $name."
    }
    # The verified template has exactly one private data volume per member.
    $volume=@($configuration.volumes.PSObject.Properties | Where-Object { $_.Name -ceq "$name-data" })
    if ($volume.Count -ne 1 -or $volume[0].Value.external -or
        $volume[0].Value.labels.'mantis.acceptance.owner' -cne $project -or
        ($volume[0].Value.name -and $volume[0].Value.name -cne "${project}_${name}-data")) { throw 'Unexpected database volume.' }
    $services[$name]=$service
    $volumes[$volume[0].Name]=$volume[0].Value
    $addresses+=@($service.networks.rf3.ipv4_address)
}
if (@($addresses | Where-Object { $_ -match '^172\.29\.42\.(11|12|13)$' } | Select-Object -Unique).Count -ne 3) {
    throw 'Diagnostic members did not declare three known private fixture addresses.'
}

New-Item -ItemType Directory -Path $inputs | Out-Null
Copy-Item -LiteralPath (Join-Path $oldStage 'seeds') -Destination $inputs -Recurse
$utf8=[Text.UTF8Encoding]::new($false)
foreach ($index in 1..3) {
    $seed=Join-Path $inputs "seeds/scylla$index.yaml"
    $content=Get-Content -Raw -LiteralPath $seed
    if (([regex]::Matches($content,[regex]::Escape($oldProject))).Count -ne 1) { throw 'Wrong source seed.' }
    [IO.File]::WriteAllText($seed,$content.Replace($oldProject,$project),$utf8)
}
$compose=Join-Path $inputs 'compose.json'
[IO.File]::WriteAllText($compose,([ordered]@{
    name=$project;services=$services;networks=[ordered]@{rf3=$configuration.networks.rf3};volumes=$volumes
} | ConvertTo-Json -Depth 30),$utf8)

function FixtureInventory {
    $filter="label=com.docker.compose.project=$project"
    $ids=@(& docker.exe ps -aq --filter $filter)
    if ($LASTEXITCODE -ne 0) { throw 'Cannot verify fixture containers.' }
    $data=@(& docker.exe volume ls -q --filter $filter)
    if ($LASTEXITCODE -ne 0) { throw 'Cannot verify fixture volumes.' }
    $network=@(& docker.exe network ls -q --filter $filter)
    if ($LASTEXITCODE -ne 0) { throw 'Cannot verify fixture network.' }
    return [ordered]@{containers=@($ids | Where-Object { $_ });volumes=@($data | Where-Object { $_ });networks=@($network | Where-Object { $_ })}
}
$before=FixtureInventory
if ($before.containers.Count -or $before.volumes.Count -or $before.networks.Count) { throw 'Diagnostic project name is already in use.' }

$completed=$false
try {
    foreach ($name in $nodes) {
        & docker.exe compose -f $compose up -d --no-build --pull never $name | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "Could not start owned member $name." }
        Start-Sleep -Seconds 120
    }
    $owned=FixtureInventory
    if ($owned.containers.Count -ne 3 -or $owned.volumes.Count -ne 3 -or $owned.networks.Count -ne 1) {
        throw 'Diagnostic fixture did not use three containers and three volumes.'
    }
    $ring=@(& docker.exe compose -f $compose exec -T scylla1 nodetool status)
    if ($LASTEXITCODE -ne 0 -or @($ring | Where-Object { $_ -match '^UN\s+' }).Count -ne 3) { throw 'Three healthy ScyllaDB members were not verified.' }
    $bootstrap=& docker.exe compose -f $compose exec -T scylla1 python3 -B /mantis-seeds/scylla-bootstrap.py $project @addresses
    if ($LASTEXITCODE -ne 0) { throw 'Authenticated TLS bootstrap failed.' }
    $topology=$bootstrap | ConvertFrom-Json
    if ($topology.owner -cne $project -or !$topology.authenticated_tls -or !$topology.durable_writes -or
        $topology.replication.mantis_dc -cne '3' -or @($topology.members).Count -ne 3) { throw 'Durable RF3 verification failed.' }
    [IO.File]::WriteAllText((Join-Path $root 'partition-topology.json'),($topology | ConvertTo-Json -Depth 10),$utf8)
    $first="$project-scylla1-1"
    & docker.exe cp $binary "${first}:/tmp/mantis-partition-probe"
    if ($LASTEXITCODE -ne 0) { throw 'Could not stage the verified probe in the owned container.' }
    & docker.exe exec --user root $first chmod 0755 /tmp/mantis-partition-probe
    if ($LASTEXITCODE -ne 0) { throw 'Could not enable the fixture-local executable.' }
    $bytes=@(& docker.exe exec $first sha256sum /tmp/mantis-partition-probe)
    if ($LASTEXITCODE -ne 0 -or $bytes.Count -ne 1 -or ($bytes[0] -split '\s+')[0] -cne $ProbeSHA256) {
        throw 'Container probe digest differs.'
    }
    $result=& docker.exe exec $first /tmp/mantis-partition-probe $project @addresses
    if ($LASTEXITCODE -ne 0) { throw 'The CQL partition probe returned an error.' }
    $rows=@($result | ConvertFrom-Json)
    if ($rows.Count -eq 1 -and $rows[0] -is [array]) { $rows=@($rows[0]) }
    if ($rows.Count -ne 24 -or @($rows | Where-Object { $_.verified -ne 100 }).Count -ne 0) {
        throw 'The CQL partition probe did not verify all sample groups.'
    }
    [IO.File]::WriteAllText((Join-Path $root 'partition-results.json'),($result -join "`n"),$utf8)
    $completed=$true
} finally {
    & docker.exe compose -f $compose down --volumes --timeout 25 | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Could not clean the owned diagnostic project.' }
    $remaining=FixtureInventory
    if ($remaining.containers.Count -or $remaining.volumes.Count -or $remaining.networks.Count) {
        throw 'Owned diagnostic project cleanup did not verify.'
    }
    if ($completed) {
        if (((Get-Item -LiteralPath $inputs).Attributes -band [IO.FileAttributes]::ReparsePoint) -or
            ((Get-Item -LiteralPath $binary).Attributes -band [IO.FileAttributes]::ReparsePoint) -or
            (Get-FileHash -Algorithm SHA256 -LiteralPath $binary).Hash.ToLowerInvariant() -cne $ProbeSHA256) {
            throw 'The owned diagnostic inputs changed identity.'
        }
        Remove-Item -Recurse -Force -LiteralPath $inputs
        Remove-Item -LiteralPath $binary
    }
    [IO.File]::WriteAllText((Join-Path $root 'partition-cleanup.json'),([ordered]@{
        fixture_owner=$project;probe_sha256=$ProbeSHA256;workload_complete=$completed
        checked_absent=$true;staged_inputs_removed=$completed;formal_release_evidence=$false
    } | ConvertTo-Json -Compress),$utf8)
}
