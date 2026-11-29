# Module reference

A map of the public modules in Kathikon v0.6.0. Each module's page in the API reference documents its functions, arguments, return values and examples. This page lists which module to open for a task.

## Entry point

| Module | Use it to |
|--------|-----------|
| `Kathikon` | Insert, cancel, retry, rerun and inspect jobs. Pause and resume queues. |

## Jobs and workers

| Module | Use it to |
|--------|-----------|
| `Kathikon.Worker` | Write a worker: the `perform/1` callback, its return values and the `unique:` option. |
| `Kathikon.Job` | Read the `%Kathikon.Job{}` struct, build a job, compute a backoff. |
| `Kathikon.Job.StateMachine` | Check which state changes are allowed. |

## Configuration and telemetry

| Module | Use it to |
|--------|-----------|
| `Kathikon.Config` | Read the `config :kathikon` settings. |
| `Kathikon.Telemetry` | Look up the telemetry events and attach the default logger. |
| `Kathikon.Timezone` | Convert times with the configured time zone. |

## Scheduling

| Module | Use it to |
|--------|-----------|
| `Kathikon.Cron` | Register, update, list and cancel recurring cron jobs. |
| `Kathikon.Cron.Expression` | Learn the cron syntax the parser accepts. |
| `Kathikon.Scheduler` | Schedule one-time or recurring jobs through the configured adapter. |
| `Kathikon.Scheduler.Behaviour` | Implement a scheduler adapter. |
| `Kathikon.Scheduler.BuiltIn` | The default adapter. |
| `Kathikon.Scheduler.Quantum` | The optional Quantum adapter. |
| `Kathikon.Scheduler.Quantum.Scheduler` | The behaviour your Quantum wrapper implements. |

## Batches

| Module | Use it to |
|--------|-----------|
| `Kathikon.Batch` | Run child jobs and a continuation job after they finish. |

## Storage

| Module | Use it to |
|--------|-----------|
| `Kathikon.Storage` | Implement a backend, or read the contract the facade calls. |
| `Kathikon.Storage.Mnesia` | The default backend. |
| `Kathikon.Storage.Mnesia.Context` | The transaction boundary of the Mnesia backend. |
| `Kathikon.Storage.Ecto` | The SQL backend, for PostgreSQL, MySQL and SQLite. |
| `Kathikon.Storage.Ecto.Migration` | Create and drop the tables from a migration. |

## Operations

| Module | Use it to |
|--------|-----------|
| `Kathikon.Report` | Summarize queues, failures and throughput. |
| `Kathikon.Dashboard` | Build a dashboard, a CLI or an RPC client on one facade. |
| `Kathikon.Dashboard.RPC` | Call the dashboard facade on another node. |
| `Kathikon.LiveDashboard.Page` | Add a Kathikon tab to Phoenix LiveDashboard. |
| `Mix.Tasks.Kathikon.Ops` | Inspect and control queues and jobs with `mix kathikon.ops`. |

## Runtime processes

These start with Kathikon. You rarely call them directly.

| Module | Role |
|--------|------|
| `Kathikon.Application` | The OTP application callback. |
| `Kathikon.Queue` | Supervises one dispatcher per queue. |
| `Kathikon.Dispatcher` | Claims and runs the jobs of one queue. |
| `Kathikon.QueueControl` | Remembers which queues are paused on this node. |
| `Kathikon.Scheduler.Promoter` | Makes due `:scheduled` jobs `:available`. |
| `Kathikon.Scheduler.BuiltIn.Tick` | Fires due cron schedules. |
| `Kathikon.Pruner` | Deletes terminal jobs after the retention period, and clears the uniqueness index rows of failed and dead jobs past it. |

## Not implemented

| Module | Status |
|--------|--------|
| `Kathikon.Lifeline` | Reserved for orphaned job recovery. `start_link/1` returns `{:error, :not_implemented}`. |

## Guides

See the [documentation index](../documentation.md) for the narrative guides.
