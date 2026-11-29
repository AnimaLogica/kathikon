# Ecto backend (PostgreSQL)

`Kathikon.Storage.Ecto` stores jobs in PostgreSQL through your app's Ecto repo. Mnesia stays the default, and nothing changes unless you opt in.

Use it when:

- more than one node, or more than one OS process, needs to see the same queue
- you already run Postgres and want jobs next to your data
- you want to enqueue from `mix run`, `bin/my_app eval`, or a one-off script and have the running app pick the job up

Stay on Mnesia for a single node that wants zero setup. It needs no database and no migration.

## Install

Kathikon depends on `ecto_sql` and `postgrex` as optional dependencies. Your app brings them:

```elixir
def deps do
  [
    {:kathikon, "~> 0.6.0"},
    {:ecto_sql, "~> 3.12"},
    {:postgrex, "~> 0.19"}
  ]
end
```

PostgreSQL 14 or newer. CI runs the full suite on 14 and 16.

## Configure

```elixir
# config/config.exs
config :kathikon,
  storage_backend: Kathikon.Storage.Ecto,
  repo: MyApp.Repo,
  autostart: false,
  queues: [default: [concurrency: 10], emails: [concurrency: 5]]
```

`autostart: false` matters. The `:kathikon` application normally starts itself at boot, before your repo exists. With this flag it starts nothing, and you start Kathikon yourself, after the repo.

## Supervise Kathikon after your repo

```elixir
# lib/my_app/application.ex
children = [
  MyApp.Repo,
  Kathikon
]

Supervisor.start_link(children, strategy: :one_for_one, name: MyApp.Supervisor)
```

`Kathikon` is a child spec (`Kathikon.child_spec/1`). It checks that the tables exist, starts the registry, queue supervisor, promoter, pruner and your configured dispatchers.

If the repo is not running when Kathikon starts, you get an `ArgumentError` that says so. If the tables are missing, you get an error that names the migration to run.

## Create the tables

Kathikon is a library, so it does not write into your `priv/repo/migrations`. Generate a migration in your app and call the Kathikon one from it:

```bash
mix ecto.gen.migration add_kathikon
```

```elixir
defmodule MyApp.Repo.Migrations.AddKathikon do
  use Ecto.Migration

  def up, do: Kathikon.Storage.Ecto.Migration.up()
  def down, do: Kathikon.Storage.Ecto.Migration.down()
end
```

```bash
mix ecto.migrate
```

This creates four tables:

| Table | Purpose |
|-------|---------|
| `kathikon_jobs` | One row per job, with queryable columns and the full job as a `payload` |
| `kathikon_history` | Lifecycle events |
| `kathikon_batches` | Batch coordination |
| `kathikon_schedules` | Cron schedules for the built-in scheduler |

In a release, run migrations the way you run your app's others (`MyApp.Release.migrate/0`). Run them before the new code starts.

## What is stored

A job row has plain columns for everything Kathikon filters on: `queue`, `state`, `priority`, `available_at`, `scheduled_at`, `inserted_at`, `finished_at`, `batch_id`, `parent_job_id`, and a `unique_fingerprint`. The whole `%Kathikon.Job{}` sits in a `payload` column as an Erlang term (`bytea`).

That choice has two effects:

- Atoms, tuples, and structs in your args come back exactly as you put them in. A job behaves the same on Mnesia and on Postgres.
- You cannot query job args with SQL, and another language cannot read them. If you need that, keep args small and store a reference to your own table.

Payloads are decoded with `binary_to_term/2` and the `:safe` option.

## Queues, and how a claim works

Queues, concurrency, priority, retries, backoff, scheduling, cancellation and batches work as they do on Mnesia. The [queues](queues-and-concurrency.md) and [retries](retries-and-errors.md) guides apply unchanged.

The difference is how nodes share work. A dispatcher claims jobs with `SELECT ... FOR UPDATE SKIP LOCKED`. Two nodes polling the same queue never claim the same job, and neither waits for the other: a node skips rows the other one holds.

Pause and resume are per node. `Kathikon.pause_queue/1` stops this node's dispatcher, not the cluster's.

## Uniqueness

`unique:` works the same as on Mnesia. The fingerprint lives on the job row, so deleting a job frees its fingerprint, and there is no separate index table.

The pruner never deletes `:failed` and `:dead` jobs. So that an old one does not block a matching insert forever (including with `period: :infinity`), the pruner sets its `unique_fingerprint` to `NULL` once it gave up more than `retention_period` ago. The job stays, and `[:kathikon, :pruner, :tick]` reports the count as `unique_cleared`. An insert also clears the stale fingerprint of its own key before it checks for a conflict, so the job stops blocking at once instead of at the next tick. This is the same behaviour as on Mnesia.

Two inserts with the same fingerprint cannot race past each other. Each insert takes a transaction-scoped advisory lock (`pg_advisory_xact_lock`) on the fingerprint, checks for a conflicting job, then writes. Only inserts with the same fingerprint wait on each other. `insert_many/2` takes its locks in sorted order, so overlapping chunks from different callers do not deadlock.

## Bulk insert

`insert_many/2` writes each chunk with one multi-row `INSERT ... ON CONFLICT DO NOTHING`, split into statements of at most 2,000 rows. Chunks that carry uniqueness take a per-job path so each fingerprint is checked under its lock.

## Enqueue from a script or `mix run`

With Mnesia, a script runs in its own VM with its own tables, so it cannot add a job to the queue your app is running. With Ecto, the job is a row in Postgres. Any process that can reach the database can insert it, and any node running a dispatcher for that queue can run it:

```bash
bin/my_app eval 'Kathikon.insert(MyApp.EmailWorker, %{"to" => "a@b.com"})'
```

The job runs on a node that has the worker module, so the script and your app must ship the same code (a release does).

There is one catch. A node that starts Kathikon also runs jobs, and `Kathikon.insert/3` starts a dispatcher for the job's queue on demand. A short script that enqueues could start claiming jobs and then exit while one is running. Set `dispatch: false` in the script's environment to enqueue without running anything:

```elixir
# config/runtime.exs
if System.get_env("KATHIKON_ENQUEUE_ONLY") do
  config :kathikon, dispatch: false
end
```

```bash
KATHIKON_ENQUEUE_ONLY=1 bin/my_app eval 'Kathikon.insert(MyApp.EmailWorker, %{})'
```

Jobs a node claims stay `running` if the node dies before finishing them. Leases and a lifeline that recovers them are planned for v0.7.0.

## Testing your app

Point your test config at a test database. The usual Ecto test alias creates and migrates it, including the Kathikon migration:

```elixir
# config/test.exs
config :kathikon,
  storage_backend: Kathikon.Storage.Ecto,
  repo: MyApp.Repo,
  autostart: false,
  poll_interval: 50
```

```elixir
# mix.exs
defp aliases do
  [test: ["ecto.create --quiet", "ecto.migrate --quiet", "test"]]
end
```

Between tests, `Kathikon.Storage.clear_jobs!()` empties all four tables.

Kathikon's own suite runs on both backends. `mix test` runs a shared storage contract against Mnesia and Ecto, and `KATHIKON_TEST_STORAGE=ecto mix test` runs the whole suite on Postgres. Both need a local Postgres. Set `PGUSER`, `PGPASSWORD`, `PGHOST`, or `PGPORT` if yours differs from the `postgres`/`postgres`/`localhost` default.

## Differences from Mnesia

| | Mnesia | Ecto |
|--|--------|------|
| Setup | None | Dependencies, migration, supervision order |
| Nodes | Mnesia cluster | Any node that reaches Postgres |
| Claiming | Mnesia transaction | `FOR UPDATE SKIP LOCKED` |
| Enqueue from another process | Not visible to the app | Visible |
| Args queryable in SQL | No | No (term payload) |

Not included: Oban.Web parity, Oban's plugin ecosystem, and Oban migration tooling.

## Related

- [Storage and embedding](storage-and-embedding.md)
- [Configuration](configuration.md)
- [Bulk enqueue](bulk-enqueue.md)
- `Kathikon.Storage`
