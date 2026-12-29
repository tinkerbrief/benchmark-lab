# TinkerBrief Benchmark Lab

Open, reproducible technology benchmarks for [TinkerBrief](https://tinkerbrief.com/). The repository is MIT licensed. Dependencies and benchmark data retain their own licenses.

## Experiments in this repository

| Experiment | State and location | What it covers |
| --- | --- | --- |
| Laravel PHP vs Laravel Go | [GitHub Actions workflow](.github/workflows/laravel-smoke.yml) | Generates the PHP and Go applications during the job, checks endpoint behavior, then benchmarks PHP-FPM + Nginx, Octane + FrankenPHP, and Laravel Go. Raw per-run evidence is uploaded as Actions artifacts. |
| Redis vs PostgreSQL job queues | [Go harness](benchmarks/redis-vs-postgres-queue/) and [workflow](.github/workflows/redis-vs-postgres-queue.yml) | Compares Redis AOF `everysec` and `always` with PostgreSQL `synchronous_commit` on and off, using steady, burst, and backlog workloads. The workflow has a short smoke mode and a full 36-cell mode. |
| n8n queue mode on a small VM | [Reproduction package](benchmarks/n8n-queue-mode-small-vps/) | Recorded local-VM comparison of regular and queue mode, including Compose files, workflow definitions, scripts, raw request/resource data, summaries, and analysis. |
| PostgreSQL vs MySQL | [Dedicated repository](https://github.com/tinkerbrief/postgresql-vs-mysql-benchmark) | Go harness, methodology, measured results, run-to-source mapping, and reproducibility checks for the published comparison. |

Two additional Actions workflows, [Redis Octane diagnostic](.github/workflows/redis-diagnostic.yml) and [phase 2](.github/workflows/redis-diagnostic-phase2.yml), investigate Laravel Octane/Redis behavior. They are diagnostic runs, separate from the queue comparison package.

## Laravel PHP vs Laravel Go

The workflow is named **Laravel application smoke and parity**, although it also runs performance measurements. It is available through `workflow_dispatch` and on pushes that change `.github/workflows/laravel-smoke.yml`.

The workflow checks out this repository, starts PostgreSQL 17.6 and Redis 7.4.5, and seeds 100,000 synthetic products across 100 categories. It creates a Laravel PHP app from a pinned scaffold and writes its API routes in the workflow. It clones Laravel Go v0.3.0 and writes its bootstrap and routes there. The app source is therefore generated inside the runner and is not currently kept as standalone `laravel-php/` and `laravel-go/` directories in this repository.

It exercises six workloads: ping, product list, product detail, product creation, stock update, and Redis-backed featured catalog. The workflow builds three production candidates:

- Laravel PHP with PHP-FPM behind Nginx
- Laravel PHP with Octane and FrankenPHP
- Laravel Go

For each workload, it uses 10, 50, 100, and 250 virtual users, five repetitions per stack and VU level, a 30-second warmup, and a 60-second measured run. It resets database state between trials, rotates stack order, captures startup and cgroup resource snapshots, and saves k6 summaries and container logs. The six workload jobs run as a matrix on GitHub-hosted Ubuntu runners.

The workflow uploads raw evidence by workload as GitHub Actions artifacts. It does not publish a consolidated benchmark report or copy the generated application source into the repository. Check the workflow run and its artifacts before citing a result. Measurements describe this runner, pinned versions, synthetic workload, and configuration only.

## Redis vs PostgreSQL job queue

The harness under [`benchmarks/redis-vs-postgres-queue/`](benchmarks/redis-vs-postgres-queue/) is a standalone Go program. The Actions workflow supports:

- **Smoke mode**, with one repetition and short windows across four engine configurations and three workloads. This checks that the harness runs and queues can be drained.
- **Full mode**, with three repetitions across the same four configurations and three workloads, producing 36 cells. Warmup duration, measured duration, and backlog seed count are workflow inputs.

The workflow collects runner and image metadata, captures Redis queue commands, samples container cgroups, runs parity checks and the queue matrix, then aggregates and validates the results before uploading artifacts. See the workflow and Go harness for exact workload behavior and output fields.

## n8n queue mode reproduction

The [ART-024 package](benchmarks/n8n-queue-mode-small-vps/README.md) is a completed local-VM experiment. It compares four n8n configurations on the same 2-vCPU guest. Its recorded measurements are specific to the pinned n8n, PostgreSQL, Redis, and VM setup, and do not predict performance on other VPS providers.

## PostgreSQL vs MySQL

The [dedicated benchmark repository](https://github.com/tinkerbrief/postgresql-vs-mysql-benchmark) contains the Go harness, methodology, measured results, run-to-source mapping, and reproducibility checks for the [published comparison](https://tinkerbrief.com/postgresql-vs-mysql/). The original source and 15 raw-event ZIP parts are available in [release v1.0.0](https://github.com/tinkerbrief/postgresql-vs-mysql-benchmark/releases/tag/v1.0.0). Results are specific to the tested versions, configurations, and shared VM. Original code is MIT licensed. Original synthetic data and results are CC BY 4.0.

## Reproducibility and scope

Read each experiment's workflow and package instructions before running it. Benchmark workflows create isolated test services and may intentionally apply sustained or high load. Do not point them at production systems. The Laravel and queue Actions workflows use synthetic data and local test-service credentials. The n8n reproduction package requires private credentials for its isolated test instance. Keep those credentials out of Git and out of production systems.
