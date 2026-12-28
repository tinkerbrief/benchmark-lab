# TinkerBrief Benchmark Lab

Open, reproducible technology benchmarks for [TinkerBrief](https://tinkerbrief.com/). MIT licensed; dependencies retain their own licenses.

## First experiment — Laravel PHP vs Laravel Go

**Status:** research and protocol draft (2026-12-09). No measured results yet.

Three deployment candidates: Laravel PHP 13.46.0 with Nginx + PHP-FPM; the same app and lockfile with Octane + FrankenPHP; official Laravel Go v0.3.0 beta as a compiled binary. The tagged Go scaffold depends on go.laravel.com v0.3.0 and requires Go 1.27. Exact PHP patch, Octane, FrankenPHP, PostgreSQL, Redis, k6 and image digests must be pinned during implementation, then recorded in the run manifest. No compatibility or performance claim until build and parity tests pass.

## Research sources

- [Laravel Go announcement](https://laravel.com/blog/introducing-laravel-for-go) (Dec 2, 2026)
- [Laravel Go installation](https://laravel.com/go/docs/installation), [deployment](https://laravel.com/go/docs/deployment), [tagged scaffold](https://github.com/laravel/go/blob/v0.3.0/go.mod), [tagged core](https://github.com/laravel/go-framework/blob/v0.3.0/go.mod)
- [Laravel PHP releases](https://github.com/laravel/framework/releases), [Octane](https://laravel.com/php/docs/octane)
- [GitHub Actions runner specifications](https://docs.github.com/en/actions/reference/runners/github-hosted-runners), [limits](https://docs.github.com/en/actions/reference/limits)

## Methodology (v0.1 candidate)

- Public standard ubuntu-24.04 runner (4 vCPU, 16 GB RAM, 14 GB SSD), no paid compute or production endpoint. Run all three configurations sequentially on the same VM per workload block.
- Use CPUs 0–1 and 2 GiB combined app budget (including Nginx), CPU 2 for PostgreSQL and Redis, CPU 3 for k6. Verify actual CPU/memory cgroups; record topology, image digests, lockfiles, commit, runner metadata and versions.
- Generate 100,000 synthetic products with deterministic IDs in PostgreSQL and 100 categories. Use identical indices, SQL semantics, JSON payloads, middleware, cache TTL and dataset. Restore seed and cache between trials; verify writes/rollback.
- 10, 50, 100, 250 constant VUs; 30-second warmup and 60-second measured phase; five repetitions per stack/workload/VU. Rotate order, record all failures, and pilot for generator/DB bottlenecks before freezing protocol. Six workloads require nine hours of measured plus warmup time overall; split by workload, with all stacks in each job, to stay below six-hour per-job limit.
- Measure successful and total requests/s, p50/p95/p99 latency, HTTP status/check errors, CPU seconds, memory idle/peak, cold startup to health check and local image size. Report median per trial and min/max/IQR, not false pooled percentiles. Retain all trial summaries and limitations; archive compact raw results in Git rather than rely solely on expiring artifacts.

## Draft API contract

| Endpoint | Workload |
|---|---|
| GET /api/ping | JSON response only |
| GET /api/products?page=1 | 20 sorted products and count |
| GET /api/products/42 | Product with category relationship |
| POST /api/products | Validate and insert; 201 or 422 |
| PATCH /api/products/{id}/stock | Transactional update and audit insert; reject negative stock |
| GET /api/catalog/featured | Identical preloaded Redis value |

Stateless JSON; identical response schema, data, validation and negative tests. Product fields: id, name, price_cents, stock, category_id. Health endpoint excluded from throughput. No benchmark until all implementations pass contract tests and build/pilot checks.

## Delivery gates

- [x] Research and repository initialization
- [ ] Implement Laravel PHP/FPM, PHP/Octane and Laravel Go equivalents
- [ ] Lock versions, Docker Compose, shared SQL seed, k6 and runner workflow
- [ ] Parity checks, smoke test, pilot and protocol freeze
- [ ] Full paired experiments, raw data, analysis and limitations
- [ ] Publish English article and reproducibility links

Planned structure: benchmarks/laravel-php-vs-go/{laravel-php,laravel-go,database,load-tests,scripts,results}; .github/workflows/laravel-benchmark.yml. These directories are implementation work, not existing results. No production credentials or real user data.


## PostgreSQL vs MySQL (ART-015)

The [dedicated benchmark repository](https://github.com/tinkerbrief/postgresql-vs-mysql-benchmark) provides the Go harness, methodology, measured results, run-to-source mapping and reproducibility checks for [the published TinkerBrief comparison](https://tinkerbrief.com/postgresql-vs-mysql/). Download the original source and all 15 raw-event ZIP parts from [release v1.0.0](https://github.com/tinkerbrief/postgresql-vs-mysql-benchmark/releases/tag/v1.0.0). Both distribution sources contain the same recorded experiment; results are specific to the tested versions, configurations and shared VM. Original code is MIT-licensed; original synthetic data and results are CC BY 4.0.

## n8n Queue Mode on a Small VPS (ART-024)

The [reproduction package](benchmarks/n8n-queue-mode-small-vps/) contains the pinned Compose configurations, n8n workflow definitions, load and sampling scripts, raw request/resource CSVs, run summaries and independent analysis for the 2-vCPU local-VM experiment. Its measurements are specific to the recorded n8n/PostgreSQL/Redis versions and local guest; they are not a public-VPS performance guarantee.
