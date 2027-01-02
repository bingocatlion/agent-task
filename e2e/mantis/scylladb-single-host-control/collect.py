"""Verify and redact the same-artifact hosted Linux capacity diagnostic."""
from hashlib import sha256
import json
from math import ceil, isfinite
from pathlib import Path
import re
import sys

ledger, fixture, evidence = map(Path, sys.argv[1:4])
runtime_exit = int(sys.argv[4])
builds = json.loads(ledger.read_text())['builds']


def optional(path):
    if path.is_file() and path.stat().st_size:
        return json.loads(path.read_text())
    return None


def p95(values):
    return sorted(values)[ceil(.95 * len(values)) - 1] if values else None


DISPATCH_STAGES = (
    'authentication', 'dispatch_prepare', 'dispatch_writer', 'dispatch_replay_lookup',
    'dispatch_workflow', 'dispatch_sandbox', 'dispatch_target', 'dispatch_target_project_accounts',
    'dispatch_target_closing', 'dispatch_command', 'dispatch_command_run_index',
    'dispatch_command_run_index_join', 'dispatch_command_report_index',
    'dispatch_command_workflow_reserve', 'dispatch_command_insert_cas', 'dispatch_enqueue', 'dispatch_attach',
)
COORDINATOR_COUNT = re.compile(
    r'^scylla_storage_proxy_coordinator_(write|cas_write|cas_read)_latency_count\{([^}]*)\}\s+(\S+)$'
)


def request_timing(sample):
    observed = sample.get('native_dispatch_stages_ms') or {}
    values = {'service_ms': sample['service_ms']}
    for name in DISPATCH_STAGES:
        key = 'execution_' + name
        if key in observed:
            values[name] = observed[key]
    assert all(type(value) in (int, float) and isfinite(value) and value >= 0 for value in values.values())
    return values


def coordinator_counts(window):
    def counts(snapshot):
        result = {}
        for member in snapshot:
            if member['name'] not in ('scylla1', 'scylla2', 'scylla3') or member['name'] in result:
                return {}
            values = {}
            for line in member['metrics']:
                matched = COORDINATOR_COUNT.fullmatch(line)
                if not matched:
                    continue
                key = (matched[1], matched[2])
                value = float(matched[3])
                if key in values or not isfinite(value) or value < 0 or not value.is_integer():
                    return {}
                values[key] = int(value)
            result[member['name']] = values
        return result

    before, after = (counts(window.get(boundary) or []) for boundary in ('before', 'after'))
    if before.keys() != {'scylla1', 'scylla2', 'scylla3'} or before.keys() != after.keys():
        return None, None
    writes = {'write': 0, 'cas_write': 0}
    serial_reads = {}
    for name, old in before.items():
        new = after[name]
        if not old or old.keys() != new.keys() or any(new[key] < previous for key, previous in old.items()):
            return None, None
        if {kind for kind, _ in old} != {'write', 'cas_write', 'cas_read'}:
            return None, None
        serial_reads[name] = 0
        for key, previous in old.items():
            kind = key[0]
            delta = new[key] - previous
            if kind == 'cas_read':
                serial_reads[name] += delta
            else:
                writes[kind] += delta
    return writes, serial_reads


def preparation_timing(samples):
    stage_names = ('prepare', 'writer', 'replay_lookup', 'project', 'workflow', 'sandbox')
    stages = {}
    for stage in stage_names:
        key = 'execution_dispatch_' + stage
        values = [sample['native_dispatch_stages_ms'][key] for sample in samples
                  if key in sample.get('native_dispatch_stages_ms', {})]
        if values:
            stages[stage] = {'samples': len(values), 'p95_ms': p95(values)}
    return {'samples': len(samples), 'foreground_stage_p95_ms': stages}


REACTOR_COUNTERS = (
    'scylla_reactor_cpu_steal_time_ms',
    'scylla_reactor_cpu_used_time_ms',
    'scylla_reactor_awake_time_ms_total',
    'scylla_reactor_sleep_time_ms_total',
)
REACTOR_LINE = re.compile(r'^(scylla_reactor_[a-z_]+)\{([^}]*)\}\s+(\S+)$')
SHARD_LABEL = re.compile(r'(?:^|,)shard="([0-9]+)"(?:,|$)')


def reactor_counters(snapshot):
    members = {}
    for member in snapshot:
        name = member['name']
        if name not in ('scylla1', 'scylla2', 'scylla3') or name in members:
            return {}
        counters = {}
        for line in member['metrics']:
            parsed = REACTOR_LINE.fullmatch(line)
            if not parsed or parsed[1] not in REACTOR_COUNTERS:
                continue
            shard = SHARD_LABEL.search(parsed[2])
            if not shard:
                continue
            key = (parsed[1], shard[1])
            value = float(parsed[3])
            if key in counters or not isfinite(value) or value < 0:
                return {}
            counters[key] = value
        members[name] = counters
    return members


def reactor_deltas(window):
    before = reactor_counters(window.get('before') or [])
    after = reactor_counters(window.get('after') or [])
    if before.keys() != {'scylla1', 'scylla2', 'scylla3'} or before.keys() != after.keys():
        return None
    result = {}
    for name, old in sorted(before.items()):
        new = after[name]
        if not old or old.keys() != new.keys() or any(new[key] < old[key] for key in old):
            return None
        if {key[0] for key in old} != set(REACTOR_COUNTERS):
            return None
        result[name] = {
            meter: {shard: new[(meter, shard)] - value for (kind, shard), value in sorted(old.items()) if kind == meter}
            for meter in REACTOR_COUNTERS
        }
    return result


manifest = fixture / 'verified-builds.txt'
assert manifest.is_file(), 'The runtime did not attest both release artifacts'
lines = manifest.read_text().splitlines()
positions = [index for index, line in enumerate(lines) if line.startswith('arm=')]
assert len(positions) == 2 and [lines[index] for index in positions] == ['arm=control', 'arm=project-snapshot']
for arm, group in zip(('control', 'candidate'), (lines[positions[0]:positions[1]], lines[positions[1]:])):
    build = builds[arm]
    expected = {
        f"source_commit={build['source_commit']}", f"source_tree={build['source_tree']}",
        f"{build['execution_sha256']}  agentflow", f"{build['runner_sha256']}  agentflow-runner",
        f"{build['linux_amd64_archive_sha256']}  mantis-linux-amd64-capacity.tar.zst",
    }
    assert expected <= set(group), 'Release artifact differs from the Windows fixture'
terminal = optional(fixture / 'terminal.json') or {}
cleanup = optional(fixture / 'cleanup.json') or {}
catalog = optional(fixture / 'catalog.json') or {}
seen_keys, seen_run_ids = set(), set()
rounds = []
timing_windows = []
warmup_settled = 0
runner, project, workflow = None, None, None
for index, arm in enumerate(('control', 'candidate', 'candidate', 'control'), start=1):
    for suffix, count, concurrency in (('-warm', 6, 3), ('', 100, 20)):
        label = f'round-{index}{suffix}'
        capacity_path = fixture / 'capacity' / f'{label}.capacity.json'
        report = optional(capacity_path)
        if report is None:
            continue
        assert catalog.get('packed_version') == 43 and catalog.get('same_runner_state'), 'Catalog v43 is required for a comparable measurement'
        assert report['target']['backend'] == 'scylladb' and report['target']['topology'] == 'linux-docker-rf3-tls-majority'
        assert report['workload'] == {'runs': count, 'concurrency': concurrency, 'request_timeout_ms': 30000}
        target = report['fixture']
        identity = (target['runner_id'], target['project_id'], target['workflow_id'])
        if runner is None:
            runner, project, workflow = identity
        assert (runner, project, workflow) == identity, 'The measured Runner, project or workflow changed'
        op = report['operations']['dispatch_create']
        assert op['verified'] == op['attempted'] == len(op['samples']) == count and not report['errors']
        assert all(s['verified'] and s['http_status'] == 201 and not s['errors'] for s in op['samples'])
        originals = {s['dispatch_key']: s['run_id'] for s in op['samples']}
        assert len(originals) == len(set(originals.values())) == count
        assert seen_keys.isdisjoint(originals) and seen_run_ids.isdisjoint(originals.values())
        seen_keys.update(originals)
        seen_run_ids.update(originals.values())
        settlement_path = fixture / 'capacity' / f'{label}.settlement.json'
        proof = optional(settlement_path)
        settled = None
        if proof is not None:
            identities = {row['dispatch_key']: row['run_id'] for row in proof['identities']}
            settled = proof['settled_with_native_runner_proof']
            assert proof['expected'] == count and 0 <= settled <= count
            assert len(identities) == settled and identities.items() <= originals.items()
        if suffix:
            warmup_settled += settled or 0
            continue
        metrics = op['service']
        observed = [s['service_ms'] for s in op['samples']]
        assert metrics['p95_ms'] == p95(observed) and metrics['p99_ms'] == sorted(observed)[ceil(.99 * count) - 1]
        retry = [s['native_dispatch_stages_ms'].get('execution_dispatch_target_retry', 0) for s in op['samples']]
        stages = {}
        for name in DISPATCH_STAGES:
            key = 'execution_' + name
            values = [s['native_dispatch_stages_ms'][key] for s in op['samples'] if key in s['native_dispatch_stages_ms']]
            stages[name] = {'samples': len(values), 'p95_ms': p95(values)}
        window = report.get('database_coordinator_window') or {}
        pressure = window.get('linux_guest_pressure') or {}
        before = (pressure.get('before') or {}).get('stall_totals_microseconds') or {}
        after = (pressure.get('after') or {}).get('stall_totals_microseconds') or {}
        stall_deltas = {}
        for kind in ('some', 'full'):
            by_resource = {}
            for name in ('cpu', 'io', 'memory'):
                first = (before.get(name) or {}).get(kind)
                last = (after.get(name) or {}).get(kind)
                by_resource[name] = last - first if type(first) is int and type(last) is int and 0 <= first <= last else None
            stall_deltas[kind] = by_resource
        replay = report['operations']['dispatch_replay']
        assert replay['verified'] == replay['attempted'] == len(replay['samples']) == count
        assert all(sample['verified'] and sample['http_status'] == 201 and not sample['errors'] for sample in replay['samples'])
        assert {sample['dispatch_key']: sample['run_id'] for sample in replay['samples']} == originals
        replay_by_key = {sample['dispatch_key']: sample for sample in replay['samples']}
        timing_windows.append({
            'round': index, 'arm': arm,
            'samples': [{'create': request_timing(sample), 'replay': request_timing(replay_by_key[sample['dispatch_key']])}
                        for sample in op['samples']],
        })
        coordinator_writes, coordinator_serial_reads = coordinator_counts(window)
        rounds.append({
            'round': index, 'arm': arm, 'service_create': metrics, 'service_replay': replay['service'],
            'server_stage_p95_ms': stages,
            'linux_host_some_stall_delta_microseconds': stall_deltas['some'],
            'linux_host_full_stall_delta_microseconds': stall_deltas['full'],
            'reactor_scheduling_ms_by_member_and_shard': reactor_deltas(window),
            'coordinator_write_count_delta': coordinator_writes,
            'coordinator_serial_read_count_delta_by_member': coordinator_serial_reads,
            'http_preparation_by_operation': {'create': preparation_timing(op['samples']), 'replay': preparation_timing(replay['samples'])},
            'client_minus_service_p95_ms': round(p95([s['client_round_trip_ms'] - s['service_ms'] for s in op['samples']]), 3),
            'runner_authority_retry_count': sum(elapsed > 0 for elapsed in retry),
            'capacity_sha256': sha256(capacity_path.read_bytes()).hexdigest(),
            'settlement_sha256': sha256(settlement_path.read_bytes()).hexdigest() if settled is not None else None,
            'original_runs_settled': settled,
        })
result = {
    'scope': 'same_artifacts_linux_single_host_scylladb_diagnostic', 'formal_release_evidence': False,
    'runtime_exit': runtime_exit, 'catalog_version': catalog.get('packed_version'), 'builds': builds,
    'terminal_reason': terminal.get('reason'), 'rounds': rounds, 'settled_warmup_runs': warmup_settled,
    'comparison_complete': terminal.get('comparison_complete') is True and len(rounds) == 4,
    'runner_credential_revoked': cleanup.get('credentialRevoked') is True and cleanup.get('runnerExit') == 'exited (0)',
}
if result['comparison_complete']:
    assert warmup_settled == 24 and all(row['original_runs_settled'] == 100 for row in rounds)
(evidence / 'capacity.json').write_text(json.dumps(result, indent=2) + '\n')
(evidence / 'dispatch-timing-samples.json').write_text(json.dumps({
    'scope': 'same_artifacts_linux_single_host_scylladb_diagnostic',
    'formal_release_evidence': False,
    'rounds': timing_windows,
}, separators=(',', ':')) + '\n')
status = f"Linux diagnostic captured {len(rounds)} measured rounds; Runner revoked={result['runner_credential_revoked']}"
print(status)
if runtime_exit or not result['comparison_complete'] or not result['runner_credential_revoked']:
    sys.exit(1)
