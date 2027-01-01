// SPDX-License-Identifier: GPL-3.0-only
import { writeFile } from 'node:fs/promises';
import { collectScyllaCoordinatorMetrics } from './controller/execution-capacity.mjs';

const [port, output] = process.argv.slice(2);
if (!/^\d{1,5}$/.test(port)) throw new Error('Expected an owned local metrics port');
const url = new URL(`http://127.0.0.1:${port}/metrics?__aggregate__=false&__help__=false`);
const response = await fetch(url, { signal: AbortSignal.timeout(5000) });
if (!response.ok) throw new Error(`Metrics endpoint returned ${response.status}`);
const exposition = await response.text();
const recognizedLabels = new Set(['class', 'iogroup', 'mountpoint', 'shard', 'instance', 'type', 'service_level']);
const observedLabels = new Set();
let unfamiliarLabelCount = 0;
for (const line of exposition.split('\n')) {
  const counter = /^scylla_io_queue_total_(?:delay_sec|exec_sec|operations|read_ops|write_ops)\{([^}]*)\}/.exec(line);
  if (!counter) continue;
  for (const field of counter[1].matchAll(/([a-z_][a-z_0-9]*)="(?:[^"\\]|\\.)*"/gi)) {
    if (recognizedLabels.has(field[1])) observedLabels.add(field[1]);
    else unfamiliarLabelCount++;
  }
}

const liveFetch = globalThis.fetch;
let result;
try {
  // Feed the one real scrape into the deployed collector without creating synthetic RF3 evidence.
  globalThis.fetch = () => Promise.resolve(new Response(exposition));
  [result] = await collectScyllaCoordinatorMetrics(true);
} finally {
  globalThis.fetch = liveFetch;
}
if (!result?.io_queue_counters) throw new Error('Collector did not return I/O evidence');
await writeFile(output, JSON.stringify({
  projection: result.io_queue_counters,
  public_label_names: [...observedLabels].sort(),
  omitted_label_count: unfamiliarLabelCount,
}, null, 2) + '\n');
