// SPDX-License-Identifier: GPL-3.0-only
import { constants } from 'node:fs';
import { lstat, open, rename, unlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { setTimeout as wait } from 'node:timers/promises';

const protocol = 'mantis_windows_rf3_host_boundary_v1';
const requestBytes = protocol + '\n';
const snapshotSchema = 'mantis_windows_host_counters_v1';
const ownerPattern = /^mantis-rf3-[0-9a-f]{8}-[0-9]{10,24}-scylla$/;
const roundPattern = /^abba-[0-9a-f]{16}-(round-[1-4])$/;
const maxAckBytes = 65536;
const missingAcknowledgement = Symbol('acknowledgement_not_yet_visible');
const defaultRequestRoot = '/rf3-host-counter-requests';
const defaultAckRoot = '/rf3-host-counter-acks';
const captureFailureReasons = new Set([
  'invalid_marker',
  'snapshot_start_failed',
  'snapshot_stream_failed',
  'snapshot_wait_failed',
  'snapshot_stop_failed',
  'snapshot_timeout',
  'snapshot_exit_code_unavailable',
  'snapshot_child_failed',
  'snapshot_output_size_invalid',
  'snapshot_json_invalid',
  'snapshot_scope_invalid',
]);

export class WindowsBoundaryError extends Error {
  constructor(code) {
    super(code);
    this.code = code;
  }
}

export function measuredWindowsHostRound(config, enabled, owner) {
  if (enabled !== '1' || config.backend !== 'scylladb' ||
      config.topology !== 'windows-docker-rf3-tls-majority' || config.runs !== 100 || config.concurrency !== 20) {
    return null;
  }
  const label = roundPattern.exec(config.batch)?.[1];
  if (!label || !ownerPattern.test(owner ?? '')) throw new WindowsBoundaryError('host_boundary_invalid_measured_scope');
  return { label, owner };
}

async function publishRequest(path, temporary) {
  try {
    await lstat(path);
    throw new WindowsBoundaryError('host_boundary_request_exists');
  } catch (error) {
    if (error.code !== 'ENOENT') throw error;
  }
  await writeFile(temporary, requestBytes, { flag: 'wx', mode: 0o644 });
  try {
    await rename(temporary, path);
  } catch (error) {
    await unlink(temporary).catch(() => {});
    throw error;
  }
}

async function readAcknowledgement(path) {
  let handle;
  try {
    handle = await open(path, constants.O_RDONLY | constants.O_NONBLOCK | constants.O_NOFOLLOW);
  } catch (error) {
    if (error.code === 'ENOENT') return missingAcknowledgement;
    throw new WindowsBoundaryError('host_boundary_ack_unreadable');
  }
  try {
    const file = await handle.stat();
    if (!file.isFile() || file.size < 2 || file.size > maxAckBytes) {
      throw new WindowsBoundaryError('host_boundary_ack_invalid');
    }
    try {
      return JSON.parse(await handle.readFile({ encoding: 'utf8' }));
    } catch {
      throw new WindowsBoundaryError('host_boundary_ack_invalid');
    }
  } finally {
    await handle.close();
  }
}

function validateAcknowledgement(ack, owner, label, phase) {
  if (ack?.schema !== protocol || ack.owner !== owner || ack.round !== label || ack.phase !== phase ||
      ack.formal_release_evidence !== false) {
    throw new WindowsBoundaryError('host_boundary_ack_wrong_scope');
  }
  if (ack.status === 'error') {
    const reason = captureFailureReasons.has(ack.reason) ? ack.reason : 'capture_failed';
    throw new WindowsBoundaryError('host_boundary_' + reason);
  }
  const snapshot = ack.snapshot;
  const first = Date.parse(snapshot?.observed_start_utc);
  const last = Date.parse(snapshot?.observed_end_utc);
  if (ack.status !== 'ok' || snapshot?.schema !== snapshotSchema || snapshot.scope !== 'diagnostic_only' ||
      snapshot.drive_letter !== 'H' || !Number.isFinite(first) || !Number.isFinite(last) || first > last) {
    throw new WindowsBoundaryError('host_boundary_ack_invalid');
  }
  return snapshot;
}

export async function captureWindowsHostBoundary(round, phase, {
  requestRoot = defaultRequestRoot, ackRoot = defaultAckRoot, timeoutMs = 35_000, pollMs = 100,
} = {}) {
  if (!/^round-[1-4]$/.test(round?.label ?? '') || !ownerPattern.test(round?.owner ?? '') ||
      !['before', 'after'].includes(phase)) {
    throw new WindowsBoundaryError('host_boundary_invalid_measured_scope');
  }
  const stem = round.label + '-' + phase;
  const request = join(requestRoot, stem + '.request');
  const acknowledgement = join(ackRoot, stem + '.ack.json');
  const canceled = new AbortController();
  let timer;
  const limit = new Promise((_, reject) => {
    timer = setTimeout(() => {
      reject(new WindowsBoundaryError('host_boundary_ack_timeout'));
      canceled.abort();
    }, timeoutMs);
  });
  async function capture() {
    let premature;
    try {
      premature = await lstat(acknowledgement);
    } catch (error) {
      if (error.code !== 'ENOENT') throw error;
    }
    if (premature) throw new WindowsBoundaryError('host_boundary_ack_exists');
    const number = Number(round.label.at(-1));
    if (phase === 'after' || number > 1) {
      const priorLabel = phase === 'after' ? round.label : 'round-' + (number - 1);
      const priorPhase = phase === 'after' ? 'before' : 'after';
      const prior = await readAcknowledgement(join(ackRoot, priorLabel + '-' + priorPhase + '.ack.json'));
      if (prior === missingAcknowledgement) throw new WindowsBoundaryError('host_boundary_predecessor_missing');
      validateAcknowledgement(prior, round.owner, priorLabel, priorPhase);
    }
    if (canceled.signal.aborted) return null;
    const requestStarted = new Date().toISOString();
    await publishRequest(request, request + '.pending');
    while (!canceled.signal.aborted) {
      const ack = await readAcknowledgement(acknowledgement);
      if (ack !== missingAcknowledgement) {
        return {
          request_started_utc: requestStarted,
          acknowledgement_seen_utc: new Date().toISOString(),
          snapshot: validateAcknowledgement(ack, round.owner, round.label, phase),
        };
      }
      await wait(pollMs, undefined, { signal: canceled.signal });
    }
    return null;
  }
  try {
    return await Promise.race([capture(), limit]);
  } catch (error) {
    if (error instanceof WindowsBoundaryError) throw error;
    throw new WindowsBoundaryError('host_boundary_transport_error');
  } finally {
    clearTimeout(timer);
  }
}
