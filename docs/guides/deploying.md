# Deploying

Kathikon stores jobs in Mnesia by default, or in PostgreSQL, MySQL or SQLite through `Kathikon.Storage.Ecto`. The first four sections cover Mnesia: its tables live in a directory tied to the node name, and these four points decide whether jobs survive a restart. If you use a SQL database, read [Ecto (PostgreSQL, MySQL, SQLite)](#ecto-postgresql-mysql-sqlite) instead.

## 1. Put the Mnesia directory on a persistent volume

On a named node, `mnesia_copies: :auto` uses `disc` copies: tables stay in memory and are logged to disk. The files go in the Mnesia directory, which defaults to `Mnesia.<node>` in the current working directory. In a container that directory is lost on every deploy.

Set it explicitly, on a volume that outlives the release:

```elixir
# config/runtime.exs
config :mnesia, dir: ~c"/var/lib/my_app/mnesia"
```

The directory must exist and be writable before the application starts. On `nonode@nohost` (for example a plain `mix run`), `:auto` uses `ram` copies and nothing is written to disk.

## 2. Use a stable node name

Mnesia records the node name in its schema. A node started under a different name does not see the tables written under the old one, even in the same directory. Give the release a fixed name:

```bash
# rel/env.sh.eex
export RELEASE_DISTRIBUTION=name
export RELEASE_NODE=my_app@127.0.0.1
```

Avoid names that include a container id or a random hostname.

## 3. One node owns the tables

Only the node that runs Kathikon opens its Mnesia tables. A second BEAM, such as a separate `mix` task on the same host, cannot open the same directory at the same time. To inspect or control jobs from outside, connect to the running node:

```bash
# Remote shell into the running release
bin/my_app remote

# Operations CLI over distribution
elixir --name ops@127.0.0.1 --cookie SECRET -S mix kathikon.ops --node my_app@127.0.0.1 summary
```

From code on another node, use `Kathikon.Dashboard.RPC.call/3`, for example `Kathikon.Dashboard.RPC.call(:"my_app@127.0.0.1", :queue_summary, [[]])`.

## 4. Back up the directory separately

The Mnesia directory is the job store. Back it up like a database, on its own schedule. A consistent copy can be taken from the running node:

```elixir
:ok = :mnesia.backup(~c"/var/backups/my_app/kathikon.bup")
```

Restore with `:mnesia.restore/2` on a node with the same name. Mnesia is coordination storage, not long-term history: completed, cancelled and discarded jobs are pruned after `retention_period`. Export telemetry if you need a durable audit trail.

## Ecto (PostgreSQL, MySQL, SQLite)

Use this section when the app runs with `storage_backend: Kathikon.Storage.Ecto`. The Mnesia points above do not apply. There is no Mnesia directory to mount, no node name to keep stable, and no single owner node. The setup itself (dependencies, configuration, the migration and supervision order) is in the [Ecto backend guide](ecto-backend.md). This section covers running it.

### 1. Provide a supported database

Kathikon keeps its tables (`kathikon_jobs`, `kathikon_history`, `kathikon_batches`, `kathikon_schedules` and `kathikon_meta`, plus `kathikon_locks` on MySQL) in your app's database. Use the same database and backup plan as the rest of your data. Managed services work.

| Database | Requirement |
|----------|-------------|
| PostgreSQL | 14 or newer. CI runs 14 and 16. |
| MySQL | 8.0.1 or newer with InnoDB (CI runs 8.0 and 8.4). Not MariaDB, which Kathikon refuses at startup. |
| SQLite | 3.35 or newer. One node only: do not run several nodes against one file, and keep it on local disk, not a network share. Use WAL mode and a `busy_timeout`. |

On MySQL, Kathikon runs its own transactions at `READ COMMITTED`, so you do not change your repo's isolation level. Check for lock-wait timeouts in the server log if claims slow down: InnoDB's `innodb_lock_wait_timeout` (50 seconds by default) bounds how long a transaction can wait for a row.

### 2. Set the poll interval and size the connection pool

Every poll, claim and state change goes through the Ecto repo, so Kathikon shares `pool_size` with your app.

**What Kathikon sends when idle.** Each dispatcher runs one claim transaction every `poll_interval` milliseconds, even when its queue is empty. It skips the claim only while the queue is paused or all its `concurrency` slots are busy. Each node also runs the promoter and the cron tick once every `scheduler_interval`, and the pruner once every `prune_interval`. Across the cluster that comes to about:

```
transactions per second = nodes × (queues × 1000 / poll_interval + 2 × 1000 / scheduler_interval)
```

| Setup | `poll_interval` | Idle transactions per second |
|-------|-----------------|------------------------------|
| 10 nodes, 5 queues | `200` (the default) | 10 × (25 + 2) = 270 |
| 10 nodes, 5 queues | `1_000` | 10 × (5 + 2) = 70 |
| 3 nodes, 2 queues | `1_000` | 3 × (2 + 2) = 12 |

The default of 200 ms suits Mnesia, where a claim is a local transaction in memory. On a database, set `poll_interval` to `1_000` or more. A job then waits up to a second to start, and a scheduled job up to `scheduler_interval` plus `poll_interval` after it is due. `poll_interval` applies to every queue on the node.

```elixir
config :kathikon,
  storage_backend: Kathikon.Storage.Ecto,
  repo: MyApp.Repo,
  poll_interval: 1_000
```

**Pool size.** At worst every dispatcher claims at the same moment the promoter and the cron tick run, so Kathikon needs about `queues + 2` connections at once on each node. It also writes one short transaction for each job that finishes. Set `pool_size` to at least what your app needs plus `queues + 2`. If your workers use the repo, add the queues' total `concurrency` as well, since every running job can hold a connection. Check the total against the database's limit: every node opens its own pool, so the database sees `nodes × pool_size` connections (PostgreSQL's `max_connections` defaults to 100, MySQL's `max_connections` to 151).

Raise the pool further when the repo's queue time (the `:queue_time` measurement of your repo's `[:my_app, :repo, :query]` telemetry event) grows under load, or when `[:kathikon, :storage, :error]` reports pool timeouts. On SQLite, keep the pool small instead: writers wait for one lock, so more connections only add waiting.

### 3. Start the repo before Kathikon, on every node

Each node must start `MyApp.Repo` before `Kathikon`, and must set `autostart: false`. A node that starts Kathikon first fails with an `ArgumentError` that names the repo. See [Supervise Kathikon after your repo](ecto-backend.md#supervise-kathikon-after-your-repo).

### 4. Run the migration before the new release starts

Generate the migration in your app and run it with the release's migrate task, before the new code serves traffic. The migration only creates the Kathikon tables (five, and a sixth on MySQL) and records the schema version. Kathikon refuses to start against tables older than the version it needs, so a release that needs a new version cannot start before its migration has run. Its `down/0` drops them with every job, history row, batch and schedule in them. Do not run it as a rollback step unless you mean to lose the queue.

### 5. Let several nodes share the queue

On PostgreSQL and MySQL, any number of nodes can run dispatchers against the same database. Each dispatcher claims jobs with `FOR UPDATE SKIP LOCKED`, so two nodes never claim the same job. SQLite is the exception: run one node. The Mnesia rule that one node owns the tables ("One node owns the tables", above) does not apply.

Three rules still apply:

- **Ship the same worker code to every node.** A job runs on whichever node claims it, so every node that polls a queue needs the worker module. A release does this by default.
- **Pause and resume are per node.** `Kathikon.pause_queue/1` stops the dispatcher on the node you call it on. To drain a queue across the cluster, pause it on each node.
- **Configure the queues each node should run.** A node runs a dispatcher for each queue in its `:queues` config, and for any queue it inserts into.

Cron needs no extra setup. Every node runs the cron tick, and each run of a schedule fires once across the cluster: the tick locks the schedule row, inserts the job and records the run in one transaction (see [Cron on several nodes](scheduling.md#cron-on-several-nodes)).

### 6. Keep scripts from running jobs

A `bin/my_app eval` script that enqueues a job can also start claiming jobs, and it exits while they run. Set `dispatch: false` for the script's environment. The [Ecto backend guide](ecto-backend.md#enqueue-from-a-script-or-mix-run) has the config and the command.

### 7. Back up with your database's tools

Back up the `kathikon_*` tables with the rest of the database: `pg_dump`, `mysqldump`, a physical backup, a copy of the SQLite file (taken with `.backup` or while the app is stopped), or your provider's snapshots. Do not use `:mnesia.backup/1` for Ecto. A restore brings the queue back to the state of the backup.

A job that a node had claimed and was running when the node died stays `running`. Kathikon has no lease or lifeline for Ecto yet (planned for v0.7.0), so check for old `running` jobs after a crash or a restore.

### 8. Prune the same way

`retention_period` applies to both backends. The pruner deletes completed, cancelled and discarded jobs past it, and keeps `:failed` and `:dead` jobs. Every node runs a pruner. Each deletes in batches of `prune_batch_size` (500 by default) with `FOR UPDATE SKIP LOCKED`, so pruners on several nodes split the work instead of waiting on each other, and a large backlog is worked off over several ticks, at most 5 seconds of deleting per tick. On Ecto, the uniqueness fingerprint is a column of the job row, so deleting a job frees its fingerprint. For the `:failed` and `:dead` jobs it keeps, the pruner sets the fingerprint to `NULL` once the job gave up more than `retention_period` ago, so an old failure stops blocking a matching insert. The job row stays. The `unique_cleared` count in the `[:kathikon, :pruner, :tick]` event reports how many fingerprints were cleared, as on Mnesia.

### 9. Ride out database outages

A failover, a short network loss or an exhausted pool makes repo calls fail for a while. Kathikon keeps running through it:

- Each dispatcher, the promoter, the pruner and the cron tick catch the error, log a warning, emit `[:kathikon, :storage, :error]`, and try again later. The wait doubles after each failure in a row, up to 30 seconds (or the process's own interval when that is longer, as for the pruner), and goes back to the configured interval after the first success. Attach a handler to that event to alert on outages.
- A job that finishes during the outage keeps its result in the dispatcher, which writes it once the database answers, with the same backoff. Its completion events fire after the write. Results held this way are lost if the node stops before the database comes back, and those jobs stay `running`, as after a node crash. If a write reached the database but its reply was lost, the retry finds the job already finished and does nothing.
- If the database is unreachable when Kathikon starts, it starts anyway, with every process backing off, and runs the storage setup again in the background until it succeeds. An error that a retry cannot fix (missing tables, an unsupported database version, a repo that is not started) still fails at startup, and if the background setup finds one later, it stops Kathikon so your supervisor sees it.
- Only connection errors, database driver errors and pool timeouts are handled this way. Any other exception still crashes the process, and its supervisor restarts it.

While the database is down, `Kathikon.insert/3` returns or raises the repo's error to the caller, as any other repo call would.

### Checks before going live

- The migration has run on the target database: `mix ecto.migrate`, or your release's migrate task.
- Each node starts with `autostart: false` and the repo first.
- `poll_interval` is `1_000` or more, and `pool_size` covers your app plus `queues + 2` on each node, within the database's connection limit.
- A test job completes end to end: `bin/my_app eval 'Kathikon.insert(MyApp.SomeWorker, %{})'`, then `Kathikon.fetch/1` on the job id shows `:completed` after the job has run.

## Related

- [Ecto backend](ecto-backend.md) - installing, configuring and testing the Ecto backend
- [Configuration](configuration.md) - `mnesia_copies`, `retention_period`
- [Storage and embedding](storage-and-embedding.md)
- [Telemetry and observability](telemetry-and-observability.md)
