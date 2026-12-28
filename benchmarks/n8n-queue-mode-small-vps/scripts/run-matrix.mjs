// ART-024 full benchmark matrix orchestrator (runs on Windows host).
// Rotated order across 3 reps. Per run: switch config (first visit), wait healthz,
// setup workflows, start sampler, drive webhook load, stop sampler, fetch artifacts.
// Once per config (rep 1): 130s scheduled-trigger window measured from Postgres.
// Usage: node run-matrix.mjs [--rep 1|2|3|all] [--only regular-capped] [--requests 200] [--concurrency 16]
// Artifacts: lab/results/<run-id>.csv[.healthz.csv], <run-id>-resources.csv, <run-id>.summary.json,
//            lab/results/logs/<run-id>-*.log, lab/results/matrix-state.json
import { spawnSync } from 'node:child_process';
import { writeFileSync, readFileSync, existsSync, mkdirSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const HERE = dirname(fileURLToPath(import.meta.url));
const LAB = join(HERE, '..');
const RESULTS = join(LAB, 'results');
mkdirSync(join(RESULTS, 'logs'), { recursive: true });
const VM = process.env.ART024_SSH_HOST;
const VMROOT = process.env.ART024_VMROOT || '~/lab/experiments/ART-024';
const BASE = process.env.ART024_BASE_URL || 'http://127.0.0.1:5678';
const OWNER_ENV = process.env.ART024_OWNER_ENV;

const args = {};
for (let i = 2; i < process.argv.length; i++) {
  if (process.argv[i].startsWith('--')) {
    const key = process.argv[i].slice(2);
    const nxt = process.argv[i + 1];
    if (nxt !== undefined && !nxt.startsWith('--')) { args[key] = nxt; i++; } else args[key] = 'true';
  }
}
if (!VM || !OWNER_ENV) throw new Error('Set ART024_SSH_HOST and ART024_OWNER_ENV; see README.md.');
const REQUESTS = parseInt(args.requests || '200', 10);
const CONC = parseInt(args.concurrency || '16', 10);
const ITERS = '3000000';
const ONLY = args.only || null;
const REP_FILTER = args.rep || 'all';

const CONFIGS = {
  A: { id: 'A', key: 'regular-uncapped', label: 'regular-uncapped', file: 'regular-uncapped.yml' },
  B: { id: 'B', key: 'regular-capped', label: 'regular-capped', file: 'regular-capped.yml' },
  C: { id: 'C', key: 'queue-1w', label: 'queue-1w', file: 'queue-1w.yml' },
  D: { id: 'D', key: 'queue-2w', label: 'queue-2w', file: 'queue-2w.yml' },
};
const ORDERS = { 1: ['A', 'B', 'C', 'D'], 2: ['D', 'C', 'B', 'A'], 3: ['B', 'A', 'D', 'C'] };

function sh(cmd, cmdArgs, opts = {}) {
  const r = spawnSync(cmd, cmdArgs, { encoding: 'utf8', maxBuffer: 64 * 1024 * 1024, ...opts });
  if (opts.quiet !== true) {
    if (r.stdout) process.stdout.write(r.stdout);
    if (r.stderr) process.stderr.write(r.stderr);
  }
  return r;
}
function ssh(remoteCmd) {
  return sh('ssh', ['-o', 'BatchMode=yes', '-o', 'ConnectTimeout=15', VM, remoteCmd], { timeout: 420000 });
}
function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

async function waitHealthz() {
  // n8n 2.41 answers /healthz before REST routes mount; require /rest/settings too.
  const deadline = Date.now() + 300000;
  let last = '';
  while (Date.now() < deadline) {
    try {
      const r = await fetch(BASE + '/rest/settings', { signal: AbortSignal.timeout(5000) });
      last = r.status;
      if (r.ok) {
        const j = await r.json().catch(() => null);
        if (j?.data?.userManagement) return true;
      }
    } catch (e) { last = String(e.message || e); }
    await sleep(3000);
  }
  throw new Error('healthz/settings timeout: ' + last);
}

const statePath = join(RESULTS, 'matrix-state.json');
const state = existsSync(statePath) ? JSON.parse(readFileSync(statePath, 'utf8')) : { runs: [], configs_visited: [], scheduled: {} };
function save() { writeFileSync(statePath, JSON.stringify(state, null, 2) + '\n'); }

async function switchConfig(cfg) {
  console.log(`\n=== SWITCH ${cfg.id} ${cfg.label} ===`);
  const r = sh('ssh', ['-o', 'BatchMode=yes', VM, `bash ${VMROOT}/scripts/vm-up.sh ${cfg.file}`]);
  if (r.status !== 0) throw new Error('vm-up failed ' + cfg.id);
  await waitHealthz();
  console.log('healthz OK');
  const s = sh('node', [join(HERE, 'setup-workflows.mjs'), '--base', BASE, '--which', 'both', '--owner-env', OWNER_ENV, '--out', join(RESULTS, `workflows-${cfg.label}.json`)]);
  if (s.status !== 0) throw new Error('setup-workflows failed ' + cfg.id);
  if (!state.configs_visited.includes(cfg.id)) state.configs_visited.push(cfg.id);
  save();
}

const SMOKE = !!args.smoke;
async function runOnce(cfg, rep) {
  const runId = SMOKE ? `smoke-${cfg.id}` : `${cfg.id}-r${rep}`;
  console.log(`\n=== RUN ${runId} (${cfg.label}) requests=${REQUESTS} conc=${CONC} ===`);
  ssh(`bash ${VMROOT}/scripts/samplerctl.sh start ${runId}`);
  const t0 = new Date();
  await sleep(2000);
  const drv = sh('node', [join(HERE, 'drive-load.mjs'), '--url', `${BASE}/webhook/art024-burst`, '--requests', String(REQUESTS), '--concurrency', String(CONC), '--run-id', runId, '--iters', ITERS, '--out', join(RESULTS, `${runId}.csv`)]);
  let summary = null;
  try { summary = JSON.parse(drv.stdout.trim().split('\n').slice(drv.stdout.trim().split('\n').indexOf('{')).join('\n')); } catch {}
  ssh(`bash ${VMROOT}/scripts/samplerctl.sh stop ${runId}`);
  ssh(`bash ${VMROOT}/scripts/vm-logs.sh ${cfg.file} ${runId}`);
  sh('scp', [`${VM}:${VMROOT}/results/${runId}-resources.csv`, join(RESULTS, `${runId}-resources.csv`)], { quiet: true });
  // Container logs stay on VM during matrix; pulled once at the end (scp wildcard hangs on Windows).
  const rec = { run_id: runId, config: cfg.label, rep, started_at: t0.toISOString(), requests: REQUESTS, concurrency: CONC, iters: ITERS, driver_exit: drv.status, summary };
  if (!SMOKE) state.runs.push(rec); else rec.smoke = true;
  if (summary) writeFileSync(join(RESULTS, `${runId}.summary.json`), JSON.stringify(rec, null, 2) + '\n');
  save();
  console.log(`RUN ${runId} done ok=${summary?.ok} failed=${summary?.failed} thr/min=${summary?.throughput_per_min}`);
  return rec;
}

async function scheduledWindow(cfg) {
  const key = cfg.id;
  if (state.scheduled[key]) { console.log(`scheduled ${key} already done, skip`); return; }
  console.log(`\n=== SCHEDULED window ${cfg.id} ${cfg.label} (130s) ===`);
  const since = new Date(Date.now() - 2000).toISOString();
  ssh(`bash ${VMROOT}/scripts/samplerctl.sh start sched-${cfg.id}`);
  await sleep(130000);
  const r = ssh(`bash ${VMROOT}/scripts/vm-sched-count.sh ${cfg.file} ${since}`);
  ssh(`bash ${VMROOT}/scripts/samplerctl.sh stop sched-${cfg.id}`);
  sh('scp', [`${VM}:${VMROOT}/results/sched-${cfg.id}-resources.csv`, join(RESULTS, `sched-${cfg.id}-resources.csv`)], { quiet: true });
  const rows = (r.stdout || '').split('\n').filter(l => l.startsWith('trigger|'));
  state.scheduled[key] = { config: cfg.label, since, window_s: 130, rows };
  writeFileSync(join(RESULTS, `sched-${cfg.id}.json`), JSON.stringify(state.scheduled[key], null, 2) + '\n');
  save();
  console.log('scheduled rows:', rows);
}

const reps = REP_FILTER === 'all' ? [1, 2, 3] : [parseInt(REP_FILTER, 10)];
for (const rep of reps) {
  let order = ORDERS[rep];
  if (ONLY) order = order.filter(id => CONFIGS[id].key === ONLY);
  let current = null;
  for (const id of order) {
    const cfg = CONFIGS[id];
    const runId = SMOKE ? `smoke-${cfg.id}` : `${cfg.id}-r${rep}`;
    if (!SMOKE && !args['sched-only'] && state.runs.some(r => r.run_id === runId)) { console.log(`skip ${runId} (already done)`); continue; }
    if (args['no-switch']) {
      await waitHealthz();
      const s = sh('node', [join(HERE, 'setup-workflows.mjs'), '--base', BASE, '--which', 'both', '--owner-env', OWNER_ENV, '--out', join(RESULTS, `workflows-${cfg.label}.json`)]);
      if (s.status !== 0) throw new Error('setup-workflows (no-switch) failed ' + cfg.id);
    } else if (current !== cfg.id) { await switchConfig(cfg); current = cfg.id; }
    if (args['sched-only']) { await scheduledWindow(cfg); continue; }
    await runOnce(cfg, rep);
    await sleep(15000); // cooldown / idle between runs
    if (rep === 1 && !SMOKE) await scheduledWindow(cfg);
  }
}
console.log('\nMATRIX DONE');
console.log(JSON.stringify(state.runs.map(r => r.run_id)));
