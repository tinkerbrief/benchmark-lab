// ART-024 independent recomputation from RAW artifacts (never from driver summaries).
// Reads: lab/results/<run>.csv, <run>.healthz.csv, <run>-resources.csv, sched-<CFG>.json
// Writes: lab/results/analysis.json and prints a table.
// Usage: node analyze-results.mjs [--results <dir>] [--out <file>]
import { readFileSync, writeFileSync, readdirSync, existsSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const HERE = dirname(fileURLToPath(import.meta.url));
const args = {};
for (let i = 2; i < process.argv.length; i++) {
  if (process.argv[i].startsWith('--')) {
    const k = process.argv[i].slice(2); const n = process.argv[i + 1];
    if (n !== undefined && !n.startsWith('--')) { args[k] = n; i++; } else args[k] = 'true';
  }
}
const RESULTS = args.results || join(HERE, '..', 'results');
const OUT = args.out || join(RESULTS, 'analysis.json');

function parseCsv(text) {
  const lines = text.trim().split(/\r?\n/);
  const head = lines[0].split(',');
  return lines.slice(1).filter(Boolean).map(l => {
    const cells = l.split(',');
    const o = {};
    head.forEach((h, i) => o[h] = cells[i]);
    return o;
  });
}
const pct = (arr, p) => arr.length ? arr[Math.min(arr.length - 1, Math.floor(p / 100 * arr.length))] : null;
const median = (arr) => { if (!arr.length) return null; const s = [...arr].sort((a, b) => a - b); return pct(s, 50); };

function memToMiB(s) {
  if (!s) return 0;
  const m = s.trim().match(/^([\d.]+)\s*(KiB|MiB|GiB|KIB|MIB|GIB|B)$/i);
  if (!m) return 0;
  const v = parseFloat(m[1]); const u = m[2].toLowerCase();
  if (u === 'gib') return v * 1024;
  if (u === 'mib') return v;
  if (u === 'kib') return v / 1024;
  return v / 1048576;
}

function analyzeResources(file) {
  if (!existsSync(file)) return null;
  const lines = readFileSync(file, 'utf8').trim().split(/\r?\n/).slice(1).filter(Boolean);
  const byTs = new Map();
  const byContainer = new Map();
  for (const line of lines) {
    const idx = line.indexOf(',');
    const ts = line.slice(0, idx);
    const rest = line.slice(idx + 1);
    const parts = rest.split('|');
    if (parts.length < 7) continue;
    const [name, cpu, memUsage, memPerc] = parts;
    const memMiB = memToMiB(memUsage.split('/')[0]);
    const cpuPct = parseFloat(cpu) || 0;
    if (!byTs.has(ts)) byTs.set(ts, { totalMiB: 0, cpuSum: 0, n: 0 });
    const t = byTs.get(ts); t.totalMiB += memMiB; t.cpuSum += cpuPct; t.n++;
    if (!byContainer.has(name)) byContainer.set(name, []);
    byContainer.get(name).push({ memMiB, cpuPct });
  }
  const totals = [...byTs.values()].map(t => t.totalMiB).sort((a, b) => a - b);
  const cpus = [...byTs.values()].map(t => t.cpuSum).sort((a, b) => a - b);
  const perContainer = {};
  for (const [name, samples] of byContainer) {
    perContainer[name] = {
      peak_mem_mib: Math.round(Math.max(...samples.map(s => s.memMiB)) * 10) / 10,
      median_mem_mib: Math.round(median(samples.map(s => s.memMiB)) * 10) / 10,
      peak_cpu_percent: Math.round(Math.max(...samples.map(s => s.cpuPct)) * 10) / 10,
    };
  }
  return {
    samples: byTs.size,
    stack_mem_mib: { peak: Math.round(pct(totals, 100) * 10) / 10, median: Math.round(median(totals) * 10) / 10 },
    stack_cpu_percent: { peak: Math.round(pct(cpus, 100) * 10) / 10, median: Math.round(median(cpus) * 10) / 10 },
    per_container: perContainer,
  };
}

const files = readdirSync(RESULTS);
const runFiles = files.filter(f => /^[A-D]-r[123]\.csv$/.test(f)).sort();
const runs = [];
for (const f of runFiles) {
  const runId = f.replace(/\.csv$/, '');
  const rows = parseCsv(readFileSync(join(RESULTS, f), 'utf8'));
  const okRows = rows.filter(r => r.ok === '1');
  const lat = okRows.map(r => parseInt(r.latency_ms, 10)).sort((a, b) => a - b);
  const errors = rows.filter(r => r.ok !== '1');
  const first = rows[0] ? new Date(rows[0].start_iso).getTime() : 0;
  const lastEnd = rows.length ? Math.max(...rows.map(r => new Date(r.start_iso).getTime() + parseInt(r.latency_ms, 10))) : 0;
  const windowS = (lastEnd - first) / 1000;
  const healthFile = join(RESULTS, `${runId}.healthz.csv`);
  const health = existsSync(healthFile) ? parseCsv(readFileSync(healthFile, 'utf8')) : [];
  const healthLat = health.map(h => parseInt(h.latency_ms, 10)).sort((a, b) => a - b);
  runs.push({
    run_id: runId,
    config: runId[0],
    requests: rows.length,
    ok: okRows.length,
    failed: errors.length,
    error_statuses: [...new Set(errors.map(e => e.status))],
    window_s_first_to_last_complete: Math.round(windowS * 100) / 100,
    throughput_per_min_window: windowS > 0 ? Math.round(okRows.length / windowS * 600) / 10 : null,
    latency_ms_ok: { p50: pct(lat, 50), p95: pct(lat, 95), p99: pct(lat, 99), max: lat.length ? lat[lat.length - 1] : null },
    healthz: { probes: health.length, p50_ms: pct(healthLat, 50), p95_ms: pct(healthLat, 95), max_ms: healthLat.length ? healthLat[healthLat.length - 1] : null, non200: health.filter(h => h.status !== '200').length },
    resources: analyzeResources(join(RESULTS, `${runId}-resources.csv`)),
  });
}

const byConfig = {};
for (const r of runs) {
  (byConfig[r.config] ||= []).push(r);
}
const configSummary = {};
for (const [cfg, rs] of Object.entries(byConfig)) {
  const pooledLat = rs.flatMap(r => {
    // recompute pooled latency from raw rows again (not from per-run percentiles)
    const rows = parseCsv(readFileSync(join(RESULTS, `${r.run_id}.csv`), 'utf8'));
    return rows.filter(x => x.ok === '1').map(x => parseInt(x.latency_ms, 10));
  }).sort((a, b) => a - b);
  configSummary[cfg] = {
    runs: rs.map(r => r.run_id),
    total_requests: rs.reduce((a, r) => a + r.requests, 0),
    total_ok: rs.reduce((a, r) => a + r.ok, 0),
    total_failed: rs.reduce((a, r) => a + r.failed, 0),
    throughput_per_min_median: median(rs.map(r => r.throughput_per_min_window).filter(v => v !== null)),
    throughput_per_min_runs: rs.map(r => r.throughput_per_min_window),
    latency_ms_pooled_ok: { p50: pct(pooledLat, 50), p95: pct(pooledLat, 95), p99: pct(pooledLat, 99), n: pooledLat.length },
    healthz_p95_ms_runs: rs.map(r => r.healthz.p95_ms),
    resources_runs: rs.map(r => ({ run_id: r.run_id, stack_peak_mib: r.resources?.stack_mem_mib?.peak ?? null, stack_median_mib: r.resources?.stack_mem_mib?.median ?? null, cpu_peak_percent: r.resources?.stack_cpu_percent?.peak ?? null })),
  };
}

const scheduled = {};
for (const f of readdirSync(RESULTS).filter(f => /^sched-[A-D]\.json$/.test(f))) {
  scheduled[f] = JSON.parse(readFileSync(join(RESULTS, f), 'utf8'));
}

const out = { generated_at: new Date().toISOString(), method: 'independent recomputation from raw per-request CSVs (ok = HTTP 200 + marker ART024 + numeric checksum); throughput = ok / (first start to last completion); resources from VM docker-stats sampler CSVs', runs, config_summary: configSummary, scheduled };
writeFileSync(OUT, JSON.stringify(out, null, 2) + '\n');
console.log('wrote', OUT);
for (const r of runs) {
  console.log(`${r.run_id}: ok=${r.ok}/${r.requests} thr/min=${r.throughput_per_min_window} p50=${r.latency_ms_ok.p50} p95=${r.latency_ms_ok.p95} healthzP95=${r.healthz.p95_ms} stackPeakMiB=${r.resources?.stack_mem_mib?.peak}`);
}
console.log('configs:', JSON.stringify(Object.fromEntries(Object.entries(byConfig).map(([k, v]) => [k, v.length])), null, 0));
