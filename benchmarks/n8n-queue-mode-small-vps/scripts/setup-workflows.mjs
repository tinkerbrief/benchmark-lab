// ART-024: create/activate owner + workflows via n8n REST API.
// Usage: node setup-workflows.mjs --base http://127.0.0.1:5678 --which webhook|sched|both --out state.json
// Owner credentials come from env ART024_OWNER_EMAIL / ART024_OWNER_PASSWORD (never stored in repo).
import { readFileSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const args = {};
for (let i = 2; i < process.argv.length; i++) {
  if (process.argv[i].startsWith('--')) args[process.argv[i].slice(2)] = process.argv[++i];
}
const BASE = args.base || 'http://127.0.0.1:5678';
const WHICH = args.which || 'both';
const OUT = args.out || null;
let email = process.env.ART024_OWNER_EMAIL;
let password = process.env.ART024_OWNER_PASSWORD;
if ((!email || !password) && args['owner-env']) {
  for (const line of readFileSync(args['owner-env'], 'utf8').split(/\r?\n/)) {
    const [k, v] = line.split('=');
    if (k === 'ART024_OWNER_EMAIL') email = v;
    if (k === 'ART024_OWNER_PASSWORD') password = v;
  }
}
if (!email || !password) { console.error('Missing ART024_OWNER_EMAIL/PASSWORD env'); process.exit(2); }

let cookie = '';
async function req(method, path, body, retry = 0) {
  const res = await fetch(BASE + path, {
    method,
    headers: { 'Content-Type': 'application/json', ...(cookie ? { Cookie: cookie } : {}) },
    body: body ? JSON.stringify(body) : undefined,
  });
  const setCookie = res.headers.get('set-cookie');
  if (setCookie) cookie = setCookie.split(';')[0];
  const text = await res.text();
  let json = null;
  try { json = JSON.parse(text); } catch {}
  return { status: res.status, json, text: text.slice(0, 600) };
}

// Owner setup (idempotent attempt) then login, with retry while the instance finishes starting
let r = await req('POST', '/rest/owner/setup', { email, firstName: 'TinkerBrief', lastName: 'Lab', password });
console.log('owner/setup ->', r.status, r.json?.message || '');
let loggedIn = false;
for (let attempt = 1; attempt <= 20 && !loggedIn; attempt++) {
  try {
    r = await req('POST', '/rest/login', { emailOrLdapLoginId: email, password });
    console.log(`login attempt ${attempt} ->`, r.status);
    loggedIn = r.status === 200;
  } catch (e) {
    console.log(`login attempt ${attempt} fetch error:`, String(e.cause?.code || e.message || e));
  }
  if (!loggedIn) await new Promise(res => setTimeout(res, 6000));
}
if (!loggedIn) { console.error('LOGIN_FAILED', r?.text); process.exit(1); }

const wfDir = join(dirname(fileURLToPath(import.meta.url)), '..', 'workflows') + '/';
const defs = [];
if (WHICH === 'webhook' || WHICH === 'both') defs.push('webhook-burst.workflow.json');
if (WHICH === 'sched' || WHICH === 'both') defs.push('scheduled-burst.workflow.json');

async function listWorkflows() {
  const res = await req('GET', '/rest/workflows?limit=100');
  return res.json?.data || [];
}

const state = {};
for (const file of defs) {
  const wf = JSON.parse(readFileSync(wfDir + file, 'utf8'));
  const existing = (await listWorkflows()).find(w => w.name === wf.name);
  let id, status;
  if (existing) {
    let upd = await req('PATCH', `/rest/workflows/${existing.id}`, wf);
    console.log(`${wf.name}: PATCH update ->`, upd.status);
    if (upd.status >= 400) {
      upd = await req('PUT', `/rest/workflows/${existing.id}`, wf);
      console.log(`${wf.name}: PUT update ->`, upd.status);
    }
    if (upd.status >= 400) {
      console.log('  update failed, deleting + recreating');
      await req('DELETE', `/rest/workflows/${existing.id}`);
      const created = await req('POST', '/rest/workflows', wf);
      console.log(`${wf.name}: POST recreate ->`, created.status);
      id = created.json?.data?.id;
      if (!id) { console.log('  body:', created.text); process.exit(1); }
    } else {
      id = existing.id;
    }
    status = upd.status;
  } else {
    const created = await req('POST', '/rest/workflows', wf);
    console.log(`${wf.name}: POST create ->`, created.status);
    id = created.json?.data?.id;
    if (!id) { console.log('  body:', created.text); process.exit(1); }
  }
  // Activate: publish with the workflow's current versionId
  const detail = await req('GET', `/rest/workflows/${id}`);
  const versionId = detail.json?.data?.versionId || detail.json?.data?.versionCounter;
  console.log(`  detail versionId=${versionId}`);
  let act = await req('POST', `/rest/workflows/${id}/publish`, { versionId: String(versionId) });
  console.log(`  publish ->`, act.status, act.status >= 400 ? act.text.slice(0, 200) : '');
  if (act.status >= 400) {
    act = await req('POST', `/rest/workflows/${id}/activate`, { versionId: String(versionId) });
    console.log(`  activate ->`, act.status, act.text.slice(0, 200));
  }
  const after = (await listWorkflows()).find(w => String(w.id) === String(id));
  console.log(`  active=${after?.active} version=${after?.versionCounter ?? after?.versionId ?? '?'}`);
  state[wf.name] = { id: String(id), file, active_after_setup: !!after?.active };
}
if (OUT) writeFileSync(OUT, JSON.stringify(state, null, 2) + '\n');
console.log('STATE', JSON.stringify(state));
