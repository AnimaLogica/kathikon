# Ecto backend (PostgreSQL, MySQL, SQLite)

`Kathikon.Storage.Ecto` stores jobs in your app's database through your Ecto repo. It supports PostgreSQL, MySQL 8 and SQLite. Mnesia stays the default, and nothing changes unless you opt in.

Use it when:

- more than one node, or more than one OS process, needs to see the same queue
- you already run PostgreSQL or MySQL and want jobs next to your data
- you want to enqueue from `mix run`, `bin/my_app eval`, or a one-off script and have the running app pick the job up

Stay on Mnesia for a single node that wants zero setup. It needs no database and no migration.

## Supported databases

| Database | Ecto adapter | Driver | Versions | Nodes |
|----------|--------------|--------|----------|-------|
| PostgreSQL | `Ecto.Adapters.Postgres` | `postgrex` | 14 or newer. CI runs 14 and 16. | Many |
| MySQL | `Ecto.Adapters.MyXQL` | `myxql` | 8.0.1 or newer. CI runs 8.0 and 8.4. MariaDB is not supported. | Many |
| SQLite | `Ecto.Adapters.SQLite3` | `ecto_sqlite3` | 3.35 or newer | One |

Kathikon reads `repo.__adapter__()` and picks the matching SQL. Any other adapter makes `Kathikon` fail at startup with an `ArgumentError` that lists the supported ones. The same suite of tests runs against all three databases, so the behaviour is the same: claims never hand one job to two dispatchers, and unique inserts never race.

Choose by where your data already lives. If your app runs Phoenix on PostgreSQL or MySQL, use that repo. SQLite is for a single node: a small app, a script, or an embedded device. Its file belongs to one machine, and it allows one writer at a time.

## Install

Kathikon depends on `ecto_sql` and the driver of your database as optional dependencies. Your app brings them. Add the driver that matches your repo:

```elixir
def deps do
  [
    {:kathikon, "~> 0.6.0"},
    {:ecto_sql, "~> 3.12"},
    {:postgrex, "~> 0.19"}
    # or {:myxql, "~> 0.8"}
    # or {:ecto_sqlite3, "~> 0.17"}
  ]
end
```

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

Raise `poll_interval` from its default of 200 ms to `1_000` or more, and add Kathikon's connections to the repo's `pool_size`. Each dispatcher runs a claim transaction on every poll, even on an empty queue. [Set the poll interval and size the connection pool](deploying.md#2-set-the-poll-interval-and-size-the-connection-pool) has the arithmetic.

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

The migration reads your repo's adapter and creates the tables for it. It creates five tables, and a sixth on MySQL:

| Table | Purpose |
|-------|---------|
| `kathikon_jobs` | One row per job, with queryable columns and the full job as a `payload` |
| `kathikon_history` | Lifecycle events |
| `kathikon_batches` | Batch coordination |
| `kathikon_schedules` | Cron schedules for the built-in scheduler |
| `kathikon_meta` | The schema version |
| `kathikon_locks` | MySQL only. 256 rows that serialize unique inserts |

In a release, run migrations the way you run your app's others (`MyApp.Release.migrate/0`). Run them before the new code starts.

### Upgrading the schema

The Kathikon schema is versioned, and this release needs version 1. The migration records the version it reached in `kathikon_meta`, and Kathikon checks it at startup: if the tables are older than the code needs, startup fails with a message that names the migration to run.

When a later release needs a new version, its changelog says so. Add a migration that pins that version, so it keeps doing the same thing after later upgrades:

```elixir
defmodule MyApp.Repo.Migrations.UpgradeKathikonToV2 do
  use Ecto.Migration

  def up, do: Kathikon.Storage.Ecto.Migration.up(version: 2)
  def down, do: Kathikon.Storage.Ecto.Migration.down(version: 2)
end
```

`up/1` runs only the steps between the recorded version and the one you name. `down(version: n)` undoes the steps down to version `n`, and `down/0` drops every Kathikon table. A schema newer than the code is accepted, so nodes of the previous release keep running while a rolling deploy migrates ahead of them. See `Kathikon.Storage.Ecto.Migration` for the details.

## What is stored

A job row has plain columns for everything Kathikon filters on: `queue`, `state`, `priority`, `available_at`, `scheduled_at`, `inserted_at`, `finished_at`, `batch_id`, `parent_job_id`, and a `unique_fingerprint`. The whole `%Kathikon.Job{}` sits in a `payload` column as an Erlang term (`bytea` on PostgreSQL, `longblob` on MySQL, `blob` on SQLite).

That choice has two effects:

- Atoms, tuples, and structs in your args come back exactly as you put them in. A job behaves the same on every backend.
- You cannot query job args with SQL, and another language cannot read them. If you need that, keep args small and store a reference to your own table.

Payloads are decoded with `binary_to_term/2` and the `:safe` option.

### Args and rolling deploys

The `:safe` option refuses to create atoms, so a node cannot decode a job whose payload names an atom it does not have. The worker module is one such atom. During a rolling deploy that adds a worker, nodes still on the old release cannot read the new worker's jobs; after one that removes a worker, the new nodes cannot read the old worker's queued jobs. Args that hold atoms, such as `%{"mode" => :fast}`, have the same problem on nodes whose code never mentions that atom.

Kathikon does not discard such a job, because another node may be able to run it. A claim leaves it `:available` and the node skips it for 10 minutes, logs a warning and emits `[:kathikon, :job, :undecodable]` once. The dashboard and `Kathikon.all/0` show it as a stub with `error: :undecodable`, and you can cancel it there. `Kathikon.fetch/1` returns `{:error, :undecodable}` on that node. If every node that polls a queue always runs the same code, `config :kathikon, undecodable: :cancel` cancels such jobs at the claim instead.

To avoid it:

- Use strings, numbers, lists and maps with string keys in args, not atoms.
- Remove a worker module only after its queued and scheduled jobs have run. Pause the queue or stop enqueueing first.
- When you add a worker, expect old nodes to skip its jobs until the deploy finishes.

## Queues, and how a claim works

Queues, concurrency, priority, retries, backoff, scheduling, cancellation and batches work as they do on Mnesia. The [queues](queues-and-concurrency.md) and [retries](retries-and-errors.md) guides apply unchanged.

The difference is how nodes share work. On PostgreSQL and MySQL a dispatcher claims jobs with `SELECT ... FOR UPDATE SKIP LOCKED`. Two nodes polling the same queue never claim the same job, and neither waits for the other: a node skips rows the other one holds. On SQLite a claim runs in an immediate transaction, so a second claimer waits for the first to commit. That is fine for one node.

Pause and resume are per node. `Kathikon.pause_queue/1` stops this node's dispatcher, not the cluster's.

## Uniqueness

`unique:` works the same as on Mnesia. The fingerprint lives on the job row, so deleting a job frees its fingerprint, and there is no separate index table.

The pruner never deletes `:failed` and `:dead` jobs. So that an old one does not block a matching insert forever (including with `period: :infinity`), the pruner sets its `unique_fingerprint` to `NULL` once it gave up more than `retention_period` ago. The job stays, and `[:kathikon, :pruner, :tick]` reports the count as `unique_cleared`. An insert also clears the stale fingerprint of its own key before it checks for a conflict, so the job stops blocking at once instead of at the next tick. This is the same behaviour as on Mnesia.

Two inserts with the same fingerprint cannot race past each other. Each insert locks the fingerprint until its transaction ends, checks for a conflicting job, then writes. Only inserts with the same fingerprint wait on each other. PostgreSQL uses a transaction-scoped advisory lock (`pg_advisory_xact_lock`). MySQL locks one of the 256 rows of `kathikon_locks`, chosen by hashing the fingerprint, so two different fingerprints now and then share a row and wait for each other. SQLite needs no lock, because its transactions never overlap. `insert_many/2` takes its locks in sorted order, so overlapping chunks from different callers do not deadlock.

## Bulk insert

`insert_many/2` writes each chunk with multi-row inserts that skip ids that already exist, split into statements of at most 2,000 rows (`INSERT ... ON CONFLICT DO NOTHING` on PostgreSQL and SQLite. MySQL has no `RETURNING`, so it looks up the existing ids first). Chunks that carry uniqueness take a per-job path so each fingerprint is checked under its lock.

## Enqueue in your own transaction

On the Ecto backend, `Kathikon.insert/3` called inside your repo's transaction joins it. The job is written only if your transaction commits, so a job is never left behind for a business write that rolled back, and a committed write never lacks its job:

```elixir
MyApp.Repo.transaction(fn ->
  {:ok, order} = MyApp.Repo.insert(order_changeset)
  {:ok, _job} = Kathikon.insert(MyApp.SendReceiptWorker, %{"order_id" => order.id})
  order
end)
```

With `Ecto.Multi`, insert the job in a `run` step:

```elixir
Ecto.Multi.new()
|> Ecto.Multi.insert(:order, order_changeset)
|> Ecto.Multi.run(:receipt, fn _repo, %{order: order} ->
  Kathikon.insert(MyApp.SendReceiptWorker, %{"order_id" => order.id})
end)
|> MyApp.Repo.transaction()
```

Other nodes and dispatchers see the job only after the commit. Until then, keep these in mind:

- **Events and side effects happen at the insert, not at the commit.** `[:kathikon, :job, :inserted]` (or `:coalesced`, with its warning for a completed job) fires when the insert runs, and fires even if your transaction later rolls back: read it as "an insert was attempted". The node also starts the queue's dispatcher at that point. Count enqueued jobs from committed data, not from that event, if a rollback is possible.
- **A unique insert holds its lock until your transaction ends.** Inserts with the same fingerprint wait for it: the advisory lock on PostgreSQL, and on MySQL the `kathikon_locks` row, which about 1 in 256 other fingerprints share. Keep transactions that enqueue unique jobs short.
- **Errors.** `{:error, :unique}` (with `on_conflict: :error`) and `{:error, {:already_exists, id}}` write nothing and leave your transaction usable, so you can handle them and go on. Any other error from Kathikon inside your transaction, such as a storage failure, an `insert_many/2` with `on_error: :abort` that stops, or a batch operation that fails, rolls back Kathikon's part, and Ecto then rolls back your whole transaction: it returns `{:error, :rollback}`.
- **MySQL.** Kathikon's own transactions run at `READ COMMITTED` and retry a deadlock up to three times. Inside your transaction it does neither: it runs at your transaction's isolation level, and a deadlock goes to your code. Under InnoDB's default `REPEATABLE READ` that is fine for inserts. Do not claim or change jobs inside a long transaction of your own.
- **SQLite.** Kathikon starts its own transactions with `BEGIN IMMEDIATE`. Inside yours it cannot, so the write lock is taken at the first write and a second writer can hit `busy_timeout`. Start the transaction as immediate yourself: `MyApp.Repo.transaction(fun, mode: :immediate)`.
- **Mnesia is different.** The default backend has its own transactions, so an insert there never joins your repo's transaction.

## Enqueue from a script or `mix run`

With Mnesia, a script runs in its own VM with its own tables, so it cannot add a job to the queue your app is running. With Ecto, the job is a row in your database. Any process that can reach the database can insert it, and any node running a dispatcher for that queue can run it:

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

Between tests, `Kathikon.Storage.clear_jobs!()` empties the Kathikon tables (it leaves the 256 rows of `kathikon_locks` alone).

With SQLite, keep the repo's `pool_size` small (5 is plenty), set `journal_mode: :wal` and a `busy_timeout`, and create the database file with `mix ecto.create` before the pool starts.

Kathikon's own suite runs on every backend. `mix test` runs a shared storage contract against Mnesia and Ecto, and `KATHIKON_TEST_STORAGE=ecto mix test` runs the whole suite on the Ecto backend. `KATHIKON_TEST_ADAPTER` picks the database: `postgres` (the default), `mysql` or `sqlite`.

| Adapter | Needs | Settings |
|---------|-------|----------|
| `postgres` | A local PostgreSQL | `PGUSER`, `PGPASSWORD`, `PGHOST`, `PGPORT`. Defaults: `postgres`, `postgres`, `localhost`. |
| `mysql` | A local MySQL 8 | `MYSQL_USER` (default `root`), `MYSQL_PASSWORD`, `MYSQL_HOST` (default `127.0.0.1`), `MYSQL_PORT` (default 3306) |
| `sqlite` | Nothing | `KATHIKON_TEST_SQLITE_PATH`, a file that every run recreates |

`KATHIKON_TEST_DB` names the database for PostgreSQL and MySQL.

To run against containers instead of local servers, the repository has a `docker-compose.yml` with PostgreSQL 14 and 16 and MySQL 8.0 and 8.4, each on its own host port, and a script that starts the container and sets the variables above:

```bash
scripts/test-db.sh postgres16            # whole suite on the Ecto backend
scripts/test-db.sh mysql84 default       # Ecto tests and storage contract only
scripts/test-db.sh mysql80 ecto --trace  # extra arguments go to mix test
scripts/test-db.sh all                   # every database in turn, SQLite included
docker compose down                      # stop the containers; data is in tmpfs
```

## Setup notes per database

### MySQL

- Use InnoDB tables, which is the default. MyISAM has no row locks.
- The migration creates key columns as `varchar(255)` with the `utf8mb4_bin` collation, so ids compare case-sensitively. Your database's default character set does not matter for them.
- Kathikon runs each of its transactions at `READ COMMITTED`, so your repo's default isolation level can stay as it is. Under InnoDB's default `REPEATABLE READ` the claim and the update of a claimed row would deadlock.
- InnoDB can still abort a transaction with a deadlock or a lock wait timeout. Kathikon retries it up to three times and then returns the error.
- Claims read one state at a time (`available`, then `retryable`) and merge the rows. This keeps `SKIP LOCKED` from locking every claimable row of the queue. The claim and promotion queries also name their index (`FORCE INDEX`), because MySQL can otherwise pick an index that needs a sort, which locks every matching row.

### SQLite

- SQLite 3.35 or newer, for `RETURNING`. Kathikon checks the version at startup.
- One node only. The database file cannot be shared across machines, and Kathikon takes no row locks on it: the single writer is what keeps claims apart.
- Set `journal_mode: :wal`, a `busy_timeout` of several seconds, and a small `pool_size`. Every Kathikon transaction starts with `BEGIN IMMEDIATE`, so writers queue behind one lock instead of failing with `database is locked`.
- Throughput is bounded by that one writer. For heavy load, or for several nodes, use PostgreSQL or MySQL.

## Differences from Mnesia

| | Mnesia | Ecto |
|--|--------|------|
| Setup | None | Dependencies, migration, supervision order |
| Nodes | Mnesia cluster | Any node that reaches the database (SQLite: one node) |
| Claiming | Mnesia transaction | `FOR UPDATE SKIP LOCKED` (SQLite: immediate transaction) |
| Enqueue from another process | Not visible to the app | Visible |
| Args queryable in SQL | No | No (term payload) |

Not included: Oban.Web parity, Oban's plugin ecosystem, and Oban migration tooling.

## Related

- [Storage and embedding](storage-and-embedding.md)
- [Configuration](configuration.md)
- [Bulk enqueue](bulk-enqueue.md)
- `Kathikon.Storage`
