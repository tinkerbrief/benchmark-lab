// ART-024: generate reader charts (SVG) from analysis.json (independent recomputation output).
// Usage: node make-charts.mjs [--results <dir>] [--assets <dir>]
import { readFileSync, writeFileSync, mkdirSync } from 'node:fs';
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
const ASSETS = args.assets || join(HERE, '..', '..', 'assets');
mkdirSync(ASSETS, { recursive: true });
const A = JSON.parse(readFileSync(join(RESULTS, 'analysis.json'), 'utf8'));

const LABELS = { A: 'Regular\nuncapped', B: 'Regular\ncapped at 4', C: 'Queue · 1 worker\n× concurrency 4', D: 'Queue · 2 workers\n× concurrency 2' };
const COLORS = { A: '#64748b', B: '#0f766e', C: '#2563eb', D: '#7c3aed' };
const ORDER = ['A', 'B', 'C', 'D'].filter(k => A.config_summary[k]);
const esc = s => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;');

function barChart({ title, yLabel, series, file, yMax, fmt }) {
  const W = 1200, H = 760, L = 110, R = 40, T = 120, B = 170;
  const pw = W - L - R, ph = H - T - B;
  const max = yMax || Math.max(...series.flatMap(s => s.values.filter(v => v !== null))) * 1.15;
  const slot = pw / series.length;
  let g = '';
  // gridlines
  for (let i = 0; i <= 4; i++) {
    const v = max * i / 4, y = T + ph - (v / max) * ph;
    g += `<line x1="${L}" y1="${y}" x2="${L + pw}" y2="${y}" stroke="#e2e8f0" stroke-width="1"/>`;
    g += `<text x="${L - 14}" y="${y + 7}" text-anchor="end" font-size="24" fill="#475569">${fmt(v)}</text>`;
  }
  series.forEach((s, i) => {
    const cx = L + slot * i + slot / 2;
    const bw = Math.min(150, slot * 0.52);
    const vals = s.values;
    const med = s.median;
    const h = (med / max) * ph;
    g += `<rect x="${cx - bw / 2}" y="${T + ph - h}" width="${bw}" height="${h}" rx="6" fill="${s.color}"/>`;
    g += `<text x="${cx}" y="${T + ph - h - 16}" text-anchor="middle" font-size="27" font-weight="700" fill="#0f172a">${fmt(med)}</text>`;
    vals.forEach((v, j) => {
      if (v === null || v === med) return;
      const y = T + ph - (v / max) * ph;
      const dx = [-bw * 0.28, bw * 0.28, 0][j % 3];
      g += `<circle cx="${cx + dx}" cy="${y}" r="9" fill="#ffffff" stroke="#0f172a" stroke-width="3"/>`;
    });
    s.label.split('\n').forEach((line, li) => {
      g += `<text x="${cx}" y="${T + ph + 44 + li * 32}" text-anchor="middle" font-size="25" fill="#334155">${esc(line)}</text>`;
    });
  });
  const svg = `<svg xmlns="http://www.w3.org/2000/svg" width="${W}" height="${H}" viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(title)}">
<rect width="${W}" height="${H}" fill="#ffffff"/>
<text x="${L}" y="56" font-size="38" font-weight="700" fill="#0f172a">${esc(title)}</text>
<text x="${L}" y="96" font-size="24" fill="#64748b">${esc(yLabel)}</text>
${g}
<text x="${L}" y="${H - 18}" font-size="22" fill="#64748b">Bar = median of 3 runs · white dots = individual runs · Source: TinkerBrief lab, 2026-12-27</text>
</svg>`;
  writeFileSync(join(ASSETS, file), svg);
  console.log('wrote', file);
}

const thr = ORDER.map(k => ({
  label: LABELS[k], color: COLORS[k],
  median: A.config_summary[k].throughput_per_min_median,
  values: A.config_summary[k].throughput_per_min_runs,
}));
barChart({
  title: 'Successful webhooks per minute on a 2-vCPU VPS',
  yLabel: 'Completed executions per minute (median of 3 runs)',
  series: thr, file: 'art024-throughput.svg',
  fmt: v => Math.round(v).toString(),
});

const mem = ORDER.map(k => ({
  label: LABELS[k], color: COLORS[k],
  median: Math.round(medianOf(A.config_summary[k].resources_runs.map(r => r.stack_peak_mib).filter(v => v !== null))),
  values: A.config_summary[k].resources_runs.map(r => r.stack_peak_mib),
}));
function medianOf(arr) { const s = [...arr].sort((a, b) => a - b); return s.length ? s[Math.floor(s.length / 2)] : 0; }
barChart({
  title: 'Peak memory of the whole n8n stack',
  yLabel: 'Peak container memory summed across the stack (MiB)',
  series: mem, file: 'art024-memory.svg',
  fmt: v => Math.round(v).toString(),
});
console.log('charts done');
