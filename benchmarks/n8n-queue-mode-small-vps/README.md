# ART-024: n8n queue mode on a small VPS

Reproducibility package for TinkerBrief's comparison of n8n regular mode and queue mode on one small, CPU-constrained machine. This is a local-VM experiment, not a rented VPS test.

## Recorded setup and scope

- n8n 2.41.6, PostgreSQL 17.11 and Redis 7.4.11 (Redis only in queue configurations).
- Ubuntu 26.04.1 guest, 2 vCPU, about 3.3 GiB guest-usable memory; Docker Engine 29.10.2 and Compose 5.8.1.
- Four configurations: A regular/unlimited; B regular/cap 4; C one queue worker at concurrency 4; D two workers at concurrency 2 each.
- Same webhook CPU-burst workflow (3,000,000 deterministic arithmetic iterations) and a scheduled CPU-burst workflow in each setup. Three rotated repetitions per configuration, 200 webhook requests per repetition, concurrency 16. A 24-request smoke test preceded the matrix.
- The files under `results/` contain the original per-request CSVs, sampler CSVs, run summaries and independent recomputation. The initial C-r1 attempt is preserved separately; it had 167/200 successful requests and is excluded from the accepted three-run median after the clean C-r1 rerun. The accepted C-r3 run still records a separate degradation (184/200).

The measured medians were A 259.2, B 251.1, C 153.0, and D 170.8 successful executions/minute. Median peak stack memory was 876, 783, 1,238, and 1,557 MiB respectively. These numbers describe this run and VM only; they are not predictions for other VPS providers.

## Reproduction

1. Use a dedicated Linux VM (not a production system) with Docker Engine, Compose, Node.js 20 or newer, and at least the stated 2-vCPU / 4-GB nominal class. Keep the load driver on a separate host so it does not consume the measured VM's CPU.
2. Copy this directory to `~/lab/experiments/ART-024` on the VM. On the VM, create a private `.env` from `.env.example`, replacing every placeholder with strong random values. Set `ART024_HOST` to the VM address reachable from the separate driver host. Never commit or share that file. For queue configs, use the same Redis password in the Compose environment.
3. Create a separate owner credential file on the load-driver host with `ART024_OWNER_EMAIL=...` and `ART024_OWNER_PASSWORD=...`; protect it with user-only filesystem permissions. The setup script reads those variables and does not store them in this repository.
4. Configure SSH from the load-driver host to the dedicated VM. Set `ART024_SSH_HOST` to the SSH alias, `ART024_BASE_URL` to the VM's n8n URL, and `ART024_OWNER_ENV` to the credential file path. The remote package path used by the orchestration scripts is `~/lab/experiments/ART-024`.
5. From this directory on the load-driver host, run `node scripts/run-matrix.mjs --rep all --requests 200 --concurrency 16`. It switches the Compose configurations over SSH, configures the same workflows, samples resources, runs the webhook driver and preserves results. Review the commands before running them; they will start and stop containers on the configured VM.
6. Recompute the stored run data with `node scripts/analyze-results.mjs`. The output is written to `results/analysis.json`. Use `node scripts/make-charts.mjs` to regenerate the charts.

For a single manually selected configuration, use `scripts/vm-up.sh <compose-file.yml>` on the dedicated VM, then `node scripts/setup-workflows.mjs --base <n8n-url> --which both --owner-env <private-credential-file>` and `node scripts/drive-load.mjs --url <n8n-url>/webhook/art024-burst --requests 200 --concurrency 16 --run-id A-r1 --out results/A-r1.csv` from the separate driver host. Do not run this against a production n8n instance.

## Files and licensing

- `compose/`, `workflows/`, and `scripts/`: runnable configs, workflow definitions, load generation, sampling and analysis.
- `results/`: raw run CSVs, independent analysis, scheduled-window records, and selected queue-worker/main logs for the C-r1 first attempt and degraded C-r3 run. The copied logs have the lab VM address replaced; they are evidence, not a guarantee of the same outcome on another host.
- This directory uses the repository-root MIT license. n8n, PostgreSQL, Redis, Node.js and other dependencies remain under their respective licenses.
- Internal editorial QA, private VM identifiers, credentials and operator-only notes are intentionally excluded.
