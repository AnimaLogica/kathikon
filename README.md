# Kathikon

[![CI](https://github.com/AnimaLogica/kathikon/actions/workflows/ci.yml/badge.svg)](https://github.com/AnimaLogica/kathikon/actions/workflows/ci.yml)
[![Coverage Status](https://coveralls.io/repos/github/AnimaLogica/kathikon/badge.svg?branch=main)](https://coveralls.io/github/AnimaLogica/kathikon?branch=main)
[![Hex version](https://img.shields.io/hexpm/v/kathikon.svg)](https://hex.pm/packages/kathikon)
[![Hex Docs](https://img.shields.io/badge/hex-docs-8A33A3.svg)](https://hexdocs.pm/kathikon)


<img width="700" height="391" alt="kathikon" src="https://github.com/user-attachments/assets/9e1d7f1c-8f98-4e00-8dac-9451655eb806" />


**Kathikon** (Greek: καθήκον, "duty" or "obligation") is a BEAM-native durable job queue for Elixir.

A job is a durable obligation. It ends completed, retried, cancelled or discarded, and is not silently lost.

Kathikon stores jobs in **Mnesia** by default and runs them on **OTP** supervisors. It needs no PostgreSQL, Redis or message broker. If you already run PostgreSQL or MySQL, the optional [Ecto backend](docs/guides/ecto-backend.md) stores jobs there instead, so several nodes and scripts share one queue. SQLite works too, for a single node.

## Features

### Core queue

1. **Durable jobs in Mnesia.** Jobs are stored in Mnesia by default, so no PostgreSQL, Redis, or broker is needed.
2. **Explicit job state machine.** There are 11 states: `scheduled`, `available`, `claimed`, `running`, `waiting_for_children`, `retryable`, `completed`, `failed`, `dead`, `discarded`, and `cancelled`.
3. **Workers.** `use Kathikon.Worker` with `perform/1`. Return values are `:ok`, `{:ok, value}`, `{:sleep, seconds}`, `{:discard, reason}`, `{:retry, reason}`, and `{:error, reason}`.
4. **Queues and concurrency.** Each queue has its own concurrency and one dispatcher. You can pause and resume a single queue or all queues.
5. **Priority and retries.** Jobs have a `priority` and a `max_attempts` limit.
6. **Cancel.** A job that has not started can be cancelled with `Kathikon.cancel/2`.
7. **Durable history.** Each job keeps a history of its state transitions.
8. **Dead jobs.** A job that used all its attempts is `:dead`. `dead_jobs/1` lists them, `retry_dead/2` inserts a new job from one and `discard_dead/2` clears one.
9. **Job uniqueness (v0.5.0).** `unique:` on a worker or on `insert/3` coalesces duplicates. The `criteria:` function picks the key, and `on_conflict: :error` can reject duplicates instead. Coalescing emits telemetry, and a warning is logged when the existing job has already completed.

### Bulk and workflows

10. **Bulk insert.** `insert_many/2` writes chunks with partial success and per-index errors.
11. **Streaming batches.** `Kathikon.Batch.open/2`, `append/2`, and `close/1` add children incrementally without holding every spec in memory.
12. **Parent/child batches.** Fan-out and fan-in workflows, with batch telemetry.

### Scheduling

13. **One-time and recurring schedules.** `Kathikon.schedule/3` accepts `at:`, `in:`, or `cron:`.
14. **Cron.** Five-field expressions where each field is `*` or one integer, matched in the configured time zone. Schedules can be updated at runtime.
15. **Scheduler adapters.** A built-in scheduler, plus an optional Quantum adapter.
16. **Promoter.** Moves due scheduled jobs to `available`.

### Retention and storage

17. **Pruner.** Deletes `completed`, `cancelled` and `discarded` jobs after `retention_period`, with their history and uniqueness entry. `dead` jobs stay until you discard them.
18. **Storage behaviour.** Mnesia is the default. Optional callbacks cover bulk writes (`insert_jobs/2`), unique inserts (`insert_unique/2`), paginated listing (`list_jobs_page/1`), batches and schedules.
19. **Ecto backend (v0.6.0).** `Kathikon.Storage.Ecto` stores jobs in PostgreSQL, MySQL 8 or SQLite through your repo. Claims use `FOR UPDATE SKIP LOCKED` (SQLite uses one writer), uniqueness uses a fingerprint column and a per-fingerprint lock, and a job enqueued from `mix run` or `eval` is picked up by the running app.

### Operations and observability

20. **Dashboard facade.** `Kathikon.Dashboard` gives queue summaries, job lists, and bulk control for UIs and RPC.
21. **Remote ops.** `Kathikon.Dashboard.RPC` makes whitelisted calls over Erlang distribution.
22. **CLI.** `mix kathikon.ops` provides `summary`, `jobs`, `show`, `pause`, `resume`, `cancel`, `retry`, `rerun`, `purge`, and `prune`.
23. **Phoenix LiveDashboard page.** `Kathikon.LiveDashboard.Page` covers queue health, pause and resume, cancel, filter, search, retry, and paginated lists.
24. **Reporting.** `Kathikon.Report` provides queue and job summaries.
25. **Telemetry.** Events are under `[:kathikon, ...]`, with a default logger you can attach.
26. **Examples and a livebook.** Runnable scripts in `examples/` and an interactive demo in `livebooks/`.

### Not built yet

- **Lifeline.** `Kathikon.Lifeline` is a placeholder that returns `{:error, :not_implemented}`. A job left `:running` by a stopped node stays that way until you act on it.
- **Leases and distributed coordination.** Planned for v0.7.0.
- **Later:** MongoDB and SQS backends, workflows, dynamic queues, rate limits and a stable API.

## Status

**v0.6.0 - Ecto storage backend**

- `Kathikon.Storage.Ecto` stores jobs in PostgreSQL 14+, MySQL 8 or SQLite 3.35+ through your Ecto repo; Mnesia stays the default
- On PostgreSQL and MySQL claims use `FOR UPDATE SKIP LOCKED`, so several nodes can share a queue; SQLite is for one node. Uniqueness uses a fingerprint column and a per-fingerprint lock
- A migration module you call from your own migration, plus `autostart: false` and `{Kathikon, []}` to start after the repo
- `dispatch: false` lets a script enqueue without running jobs
- One storage contract test suite runs against both backends

**v0.5.0 - Job uniqueness**

- `use Kathikon.Worker, unique: [period:, criteria: fun]` and the `:unique` option of `insert/3`, `insert_many/2` and `schedule/3`; insert-level options merge over the worker's
- Duplicate enqueues coalesce to the existing in-flight or completed job; `criteria:` picks what counts as a duplicate, and `[:kathikon, :job, :coalesced]` reports each coalesce
- Mnesia `:kathikon_unique` fingerprint index

**v0.4.0 - Bulk job submission**

- `Kathikon.insert_many/2` is a chunked enqueue of independent jobs
- `Kathikon.Batch.open/2`, `append/2` and `close/1` stream map and reduce children without holding every spec in memory
- Storage `insert_jobs/2`, implemented transactionally by Mnesia

**v0.3.0 - LiveDashboard**

- `Kathikon.LiveDashboard.Page` adds a Kathikon tab to Phoenix LiveDashboard
- Pause, resume, cancel, filter, search, retry, and paginated job lists
- Phoenix setup guide, Playground demo, and Livebook

![Kathikon LiveDashboard](https://raw.githubusercontent.com/AnimaLogica/kathikon/main/docs/screenshots/dashboard-screenshot.png)

**v0.2.1 - Operations tooling**

- `Kathikon.Dashboard` - inspect and control facade for UIs and RPC
- `mix kathikon.ops` is a terminal CLI (`summary`, `jobs`, pause and resume, retry, purge and more)
- Remote ops over Erlang distribution (`Kathikon.Dashboard.RPC`)

**v0.2.0 - Control, scheduling, batches, and correctness**

- Storage behaviour with atomic lifecycle operations
- Formal job state machine and durable history
- Dead-letter queue with rerun semantics
- `Kathikon.schedule/3` and scheduler adapters (built-in + optional Quantum)
- Management and reporting APIs
- Parent/child batch workflows

Previous: **v0.1.0 - Phase 1: Durable Job Queue**

## Installation

```elixir
def deps do
  [
    {:kathikon, "~> 0.6.0"}
  ]
end
```

The [Quick start](docs/guides/quick-start.md) guide covers configuration, a worker and a first job. In short:

Define a worker:

```elixir
defmodule MyApp.EmailWorker do
  use Kathikon.Worker

  @impl true
  def perform(%Kathikon.Job{args: %{"email" => email}}) do
    MyApp.Mailer.deliver(email)
    :ok
  end
end
```

Configure queues:

```elixir
# config/config.exs
config :kathikon,
  queues: [
    default: [concurrency: 10],
    emails: [concurrency: 5]
  ]
```

Enqueue jobs:

```elixir
{:ok, job} = Kathikon.insert(MyApp.EmailWorker, %{"email" => "user@example.com"})

{:ok, job} =
  Kathikon.insert(MyApp.EmailWorker, %{"email" => "user@example.com"},
    queue: :emails,
    priority: 5,
    schedule_in: 60,
    max_attempts: 10
  )
```

Cancel a job that has not started:

```elixir
{:ok, job} = Kathikon.cancel(job_id)
```

## Architecture

```
Kathikon.Supervisor
├── Registry
├── Kathikon.QueueControl
├── Kathikon.Queue.Supervisor (rest_for_one)
│   ├── Kathikon.Queue (DynamicSupervisor)
│   │   └── Kathikon.Dispatcher (one per queue)
│   └── Kathikon.Queue.Starter
├── Kathikon.Scheduler.Promoter
├── Kathikon.Pruner
└── Kathikon.Scheduler.BuiltIn.Tick (cron)
```

| Module | Role |
|--------|------|
| `Kathikon.Job` | The job struct. `Kathikon.Job.StateMachine` holds the transition rules |
| `Kathikon.Worker` | Worker behaviour (`perform/1`) |
| `Kathikon.Storage` | Storage behaviour. Backends: `Kathikon.Storage.Mnesia` (default) and `Kathikon.Storage.Ecto` |
| `Kathikon.Dashboard` | Ops facade: queue summary, job lists and bulk control |
| `Kathikon.Report` | Queue and job summaries |
| `Kathikon.Batch` | Parent and child jobs with a continuation job |
| `Kathikon.Scheduler.Promoter` | Makes due scheduled jobs available |
| `Kathikon.Pruner` | Enforces retention on terminal jobs |
| `Kathikon.Telemetry` | `[:kathikon, ...]` telemetry events |

## Job states

```
scheduled -> available -> claimed -> running -> completed

scheduled, available, claimed -> cancelled
running -> retryable -> claimed (after the backoff)
running -> failed -> dead
running -> discarded
dead -> discarded (discard_dead/2)
running -> scheduled (sleep)
running -> waiting_for_children -> completed or failed
```

`Kathikon.Job.StateMachine` lists every allowed transition. See [Job lifecycle](docs/job_lifecycle.md).

## Telemetry

Kathikon emits standard telemetry events. See [Telemetry guide](docs/guides/telemetry-and-observability.md) for the full list. Highlights:

- Job: `[:kathikon, :job, :inserted]`, `:coalesced`, `:claimed`, `:started`, `:completed`, `:failed`, `:sleep`, `:retry`, `:discard`, `:cancel`, `:dead` and `:prune`
- Bulk: `[:kathikon, :job, :inserted_many]` once per `insert_many/2` chunk
- Runtime: `[:kathikon, :scheduler, :tick]`, `[:kathikon, :scheduler, :cron_tick]`, `[:kathikon, :scheduler, :fired]`, `[:kathikon, :pruner, :tick]`, `[:kathikon, :dispatcher, :poll]`

Attach the default logger in development:

```elixir
Kathikon.Telemetry.attach_default_logger()
```

## Configuration

| Key | Default | Description |
|-----|---------|-------------|
| `:queues` | `[default: [concurrency: 10]]` | Queue names and concurrency |
| `:poll_interval` | `200` | Dispatcher poll interval (ms) |
| `:scheduler_interval` | `1000` | Scheduler tick interval (ms) |
| `:prune_interval` | `60000` | Pruner tick interval (ms) |
| `:retention_period` | `7 days` | How long the pruner keeps terminal jobs (ms) |
| `:max_attempts` | `20` | Default retry limit |
| `:storage_backend` | `Kathikon.Storage.Mnesia` | Storage implementation |
| `:repo` | none | Ecto repo, for `Kathikon.Storage.Ecto` |
| `:autostart` | `true` | Start Kathikon with the application. `false` to start it from your own supervision tree |
| `:dispatch` | `true` | Run dispatchers on this node. `false` for scripts that only enqueue |
| `:mnesia_copies` | `:auto` | Mnesia storage: `:ram`, `:disc` or `:auto` (`ram` on `nonode@nohost` and Livebook nodes) |

[Configuration](docs/guides/configuration.md) lists every key.

## Examples

Runnable scripts under `examples/`. Run one with `mix run examples/<name>.exs`:

| Script | Demonstrates |
|--------|----------------|
| [basic_worker.exs](examples/basic_worker.exs) | Insert and poll status |
| [scheduled_job.exs](examples/scheduled_job.exs) | `schedule` with `:at` / `:in` |
| [dead_letter_retry.exs](examples/dead_letter_retry.exs) | Failures, dead letter, rerun |
| [batch_fanout_fanin.exs](examples/batch_fanout_fanin.exs) | Parent and child batches |
| [bulk_enqueue.exs](examples/bulk_enqueue.exs) | `insert_many/2` |
| [benchmark_bulk_enqueue.exs](examples/benchmark_bulk_enqueue.exs) | `insert/3` against `insert_many/2` |
| [live_dashboard_ops.exs](examples/live_dashboard_ops.exs) | Control panel and LiveDashboard in Phoenix Playground |
| [reporting.exs](examples/reporting.exs) | `Kathikon.Report` summaries |
| [quantum_scheduler_adapter.exs](examples/quantum_scheduler_adapter.exs) | Optional Quantum scheduler |

## Operations CLI

Inspect and control a node from the terminal:

```bash
mix kathikon.ops summary
mix kathikon.ops jobs --queue default --tab completed --limit 20
mix kathikon.ops pause --all
```

Remote (named node + matching cookie on both sides):

```bash
elixir --name ops@127.0.0.1 --cookie SECRET -S mix kathikon.ops --node kathikon@127.0.0.1 summary
```

See [Management API](docs/management_api.md) and `Kathikon.Dashboard` docs.

## Roadmap

| Release | Focus |
|---------|--------|
| v0.1.0 | Durable job queue (done) |
| v0.2.0 | Control, scheduling, batches, and correctness (done) |
| v0.2.1 | Operations tooling: Dashboard facade, CLI, and RPC (done) |
| v0.3.0 | LiveDashboard page for a Phoenix app (done) |
| v0.4.0 | Bulk job submission, chunked insert (done) |
| v0.5.0 | Job uniqueness with `criteria:` functions (done) |
| v0.6.0 | Ecto storage backend (PostgreSQL, MySQL, SQLite) (done) |
| v0.7.0 | Distributed coordination: leases, lifeline, worker ownership |
| later | Workflows/DAGs, MongoDB, SQS, dynamic queues, rate limits, stable API |

## Documentation

Generate HTML docs with [ExDoc](https://github.com/elixir-lang/ex_doc):

```bash
mix docs
open doc/index.html
```

- **[Documentation index](docs/documentation.md)**: guides and module reference
- [CHANGELOG](CHANGELOG.md): release history
- [Quick start](docs/guides/quick-start.md)
- [Ecto backend (PostgreSQL, MySQL, SQLite)](docs/guides/ecto-backend.md)
- [LiveDashboard in a Phoenix app](docs/guides/live-dashboard.md)
- [Deploying](docs/guides/deploying.md) - Mnesia directory, node names, backups
- [Module reference](docs/reference/modules.md)
- [Configuration](docs/guides/configuration.md)
- [Interactive demo (Livebook)](https://hexdocs.pm/kathikon/kathikon_demo.html)

## License

MIT. See [LICENSE](LICENSE).
