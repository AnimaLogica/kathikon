# Kathikon documentation

Kathikon (καθήκον, "duty" or "obligation") is a BEAM-native durable job queue for Elixir. Jobs are persisted in Mnesia (default) or in PostgreSQL, MySQL or SQLite through Ecto, executed by OTP supervisors and dispatchers, and tracked through an explicit state machine.

**Current release:** v0.6.0, the Ecto storage backend for PostgreSQL, MySQL and SQLite (`Kathikon.Storage.Ecto`).

Earlier releases: v0.5.0 job uniqueness, v0.3.0 the LiveDashboard page (`Kathikon.LiveDashboard.Page`), v0.2.1 operations tooling (`Kathikon.Dashboard`, `mix kathikon.ops`) and v0.2.0 control, scheduling, batches and correctness. See the [changelog](../CHANGELOG.md).

## Guides

| Guide | What you will learn |
|-------|---------------------|
| [Quick start](guides/quick-start.md) | Install, configure, define a worker, enqueue your first job |
| [Workers](guides/workers.md) | The `Kathikon.Worker` behaviour, return values, errors |
| [Queues and concurrency](guides/queues-and-concurrency.md) | Multiple queues, dispatcher concurrency, isolation |
| [Scheduling](guides/scheduling.md) | `schedule_in`, `schedule_at`, cron, scheduler promotion |
| [Scheduling reference](scheduling.md) | One-time and recurring schedules, timezone |
| [Retries and errors](guides/retries-and-errors.md) | Backoff, `max_attempts`, dead-letter, error recording |
| [Cancellation](guides/cancellation.md) | Which states can be cancelled, API usage |
| [Storage](storage.md) | Storage behaviour, Mnesia tables, lifecycle |
| [Storage and embedding](guides/storage-and-embedding.md) | Startup, Livebook, tests, backends |
| [Ecto backend](guides/ecto-backend.md) | Database setup, migration, supervision order, enqueueing from scripts |
| [Job lifecycle](job_lifecycle.md) | States, transitions and history events |
| [Batches](batches.md) | Parent and child jobs with a continuation job |
| [Bulk enqueue](guides/bulk-enqueue.md) | `insert_many/2` and streaming batch append |
| [Management API](management_api.md) | Retry, rerun, dead jobs, queue control, ops CLI |
| [LiveDashboard](guides/live-dashboard.md) | Add the Kathikon tab to a Phoenix LiveDashboard |
| [Dashboard spec](dashboard_spec.md) | Operator UI layout, state tabs and API mapping |
| [Reporting](reporting.md) | Queue and failure summaries |
| [Telemetry](guides/telemetry-and-observability.md) | Events, measurements, metadata and custom handlers |
| [Configuration](guides/configuration.md) | Every `config :kathikon` key |
| [Deploying](guides/deploying.md) | Mnesia directory, node name, single owner node, backups |
| [Quantum adapter](quantum_adapter.md) | Optional Quantum scheduler integration |
| [Architecture](architecture.md) | Supervision tree and runtime processes |

## Reference

| Document | Contents |
|----------|----------|
| [Module reference](reference/modules.md) | Which module to use for which task |
| [Interactive demo](https://hexdocs.pm/kathikon/kathikon_demo.html) | Livebook walkthrough ([source](../livebooks/kathikon_demo.livemd)) |
| [LiveDashboard livebook](https://hexdocs.pm/kathikon/live_dashboard.html) | The control panel and the LiveDashboard page ([source](../livebooks/live_dashboard.livemd)) |

## Examples

Runnable scripts in `examples/` at the project root. Run one with `mix run examples/<name>.exs`:

| Script | Demonstrates |
|--------|----------------|
| `examples/basic_worker.exs` | Insert and poll status |
| `examples/scheduled_job.exs` | `schedule` with `:at` / `:in` |
| `examples/dead_letter_retry.exs` | Failures, dead letter, rerun |
| `examples/batch_fanout_fanin.exs` | Parent/child batches |
| `examples/bulk_enqueue.exs` | Independent `insert_many/2` |
| `examples/benchmark_bulk_enqueue.exs` | `insert/3` versus chunked `insert_many/2` |
| `examples/reporting.exs` | `Kathikon.Report` summaries |
| `examples/live_dashboard_ops.exs` | Playground control panel and LiveDashboard |
| `examples/quantum_scheduler_adapter.exs` | Optional Quantum scheduler |

## Architecture at a glance

```
Kathikon.Supervisor
├── Registry
├── Kathikon.Queue          (DynamicSupervisor, one Dispatcher per queue)
├── Kathikon.QueueControl
├── Kathikon.Scheduler.Promoter   (makes due :scheduled jobs :available)
├── Kathikon.Scheduler.BuiltIn.Tick   (fires cron schedules, optional)
└── Kathikon.Pruner         (deletes terminal jobs after the retention period)
```

Public API: `Kathikon.insert/3`, `Kathikon.insert_many/2`, `Kathikon.schedule/3`, `Kathikon.cancel/2`, `Kathikon.fetch/1`, `Kathikon.status/1`, `Kathikon.history/1`, `Kathikon.all/0`, `Kathikon.start_queue/1`, `Kathikon.claim/2`, `Kathikon.retry/2`, `Kathikon.dead_jobs/1`, `Kathikon.Batch.open/2`, `Kathikon.Dashboard.*`, `mix kathikon.ops`.
