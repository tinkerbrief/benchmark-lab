// ART-024 closed-loop webhook load driver (runs on the Windows host, not the VM,
// so driver CPU does not steal from the measured 2 vCPU).
// Usage: node drive-load.mjs --url http://127.0.0.1:5678/webhook/art024-burst
//        --requests 240 --concurrency 16 --run-id A-r1 --out run.csv [--iters 300000] [--timeout-ms 120000]
import { writeFileSync } from 'node:fs';

const args = {};
for (let i = 2; i < process.argv.length; i++) {
  if (process.argv[i].startsWith('--')) args[process.argv[i].slice(2)] = process.argv[++i];
}
const URL_ = args.url;
const N = parseInt(args.requests || '240', 10);
const C = parseInt(args.concurrency || '16', 10);
const RUN_ID = args['run-id'] || 'run';
const OUT = args.out;
const ITERS = parseInt(args.iters || '3000000', 10);
const TIMEOUT = parseInt(args['timeout-ms'] || '120000', 10);
if (!URL_ || !OUT) { console.error('Missing --url/--out'); process.exit(2); }

const rows = [];
let nextSeq = 0;
const started = Date.now();

async function worker(wid) {
  while (true) {
    const seq = nextSeq++;
    if (seq >= N) return;
    const t0 = Date.now();
    const iso = new Date(t0).toISOString();
    let status = 0, ok = 0, err = '';
    try {
      const res = await fetch(URL_, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ iters: ITERS, run_id: RUN_ID, seq }),
        signal: AbortSignal.timeout(TIMEOUT),
      });
      status = res.status;
      const text = await res.text();
      try {
        const j = JSON.parse(text);
        ok = (status === 200 && j.marker === 'ART024' && typeof j.checksum === 'number') ? 1 : 0;
        if (!ok) err = text.slice(0, 120).replace(/[\n,]/g, ' ');
      } catch { err = ('NONJSON:' + text.slice(0, 100)).replace(/[\n,]/g, ' '); }
    } catch (e) {
      err = String(e.name || e.message || e).slice(0, 120).replace(/[\n,]/g, ' ');
    }
    rows.push({ seq, wid, start_iso: iso, latency_ms: Date.now() - t0, status, ok, err });
  }
}

// Healthz probes every 1s during the run (editor/main responsiveness proxy)
const healthRows = [];
const base = new URL(URL_).origin;
const healthTimer = setInterval(async () => {
  const t0 = Date.now();
  let st = 0;
  try { const r = await fetch(base + '/healthz', { signal: AbortSignal.timeout(10000) }); st = r.status; await r.text(); } catch {}
  healthRows.push({ iso: new Date(t0).toISOString(), latency_ms: Date.now() - t0, status: st });
}, 1000);

await Promise.all(Array.from({ length: C }, (_, i) => worker(i)));
clearInterval(healthTimer);
const elapsedS = (Date.now() - started) / 1000;

const header = 'seq,worker,start_iso,latency_ms,status,ok,error';
const lines = rows.sort((a, b) => a.seq - b.seq).map(r => [r.seq, r.wid, r.start_iso, r.latency_ms, r.status, r.ok, `"${r.err}"`].join(','));
writeFileSync(OUT, [header, ...lines].join('\n') + '\n');
writeFileSync(OUT.replace(/\.csv$/, '') + '.healthz.csv', 'iso,latency_ms,status\n' + healthRows.map(r => `${r.iso},${r.latency_ms},${r.status}`).join('\n') + '\n');

const okRows = rows.filter(r => r.ok === 1);
const lat = okRows.map(r => r.latency_ms).sort((a, b) => a - b);
const pct = (p) => lat.length ? lat[Math.min(lat.length - 1, Math.floor(p / 100 * lat.length))] : null;
const summary = {
  run_id: RUN_ID, requests: N, concurrency: C, elapsed_s: +elapsedS.toFixed(2),
  ok: okRows.length, failed: N - okRows.length,
  throughput_per_min: +(okRows.length / elapsedS * 60).toFixed(1),
  latency_ms: { p50: pct(50), p95: pct(95), p99: pct(99), max: lat.length ? lat[lat.length - 1] : null },
  healthz_probes: healthRows.length,
  healthz_p95_ms: healthRows.length ? healthRows.map(r => r.latency_ms).sort((a, b) => a - b)[Math.floor(0.95 * healthRows.length)] : null,
};
console.log(JSON.stringify(summary, null, 2));
