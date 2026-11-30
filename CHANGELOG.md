# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.6.0] - 2026-11-27

### Added

- `Kathikon.Storage.Ecto`: a SQL storage backend that runs through your app's Ecto repo, for PostgreSQL 14 or newer, MySQL 8.0.1 or newer and SQLite 3.35 or newer. Select it with `config :kathikon, storage_backend: Kathikon.Storage.Ecto, repo: MyApp.Repo`. Mnesia stays the default. The backend picks its SQL from `repo.__adapter__()` and `setup/0` raises for any other adapter, for MariaDB and for a server below the minimum version.
- MySQL: key columns are `varchar` with the `utf8mb4_bin` collation and payloads are `longblob`. Unique inserts lock one of the 256 rows of a new `kathikon_locks` table, because MySQL has no advisory lock that ends with the transaction. Claims run one `SKIP LOCKED` select per state with the claim index pinned (`FORCE INDEX`), and every Kathikon transaction runs at `READ COMMITTED` and is retried up to three times after a deadlock or lock wait timeout.
- SQLite: for one node. Every transaction starts with `BEGIN IMMEDIATE`, so writers queue and no row locks are needed. History events are ordered by `rowid`.
- `Kathikon.Storage.Ecto.Migration.up/1` and `down/1` create and drop `kathikon_jobs`, `kathikon_history`, `kathikon_batches`, `kathikon_schedules` and `kathikon_meta`, and `kathikon_locks` on MySQL. Call them from a migration in your own app. The schema is versioned: this release is version 1, `kathikon_meta` records the version an install reached, `up(version: n)` runs only the missing steps, and `setup/0` refuses to start against tables older than the code needs, naming the migration to run. Later releases add versions without changing what version 1 does.
- `kathikon_schedules.last_fired_at` holds each schedule's last run time as a column.
- Optional storage callback `c:Kathikon.Storage.lock_schedule/2` and the facade `Kathikon.Storage.lock_schedule/2`: run a function on a schedule under a write lock, in one transaction. Mnesia and the Ecto backend implement it.
- Queryable columns (`queue`, `state`, `priority`, `available_at`, `scheduled_at`, `inserted_at`, `finished_at`, `batch_id`, `parent_job_id`, `unique_fingerprint`) plus a `payload` column that holds the full `%Kathikon.Job{}` as an Erlang term, so atoms and tuples in args survive unchanged.
- On PostgreSQL and MySQL, dispatchers claim jobs with `FOR UPDATE SKIP LOCKED`, so several nodes can share a queue and never claim the same job.
- Uniqueness uses the `unique_fingerprint` column and a transaction-scoped lock per fingerprint (an advisory lock on PostgreSQL, a `kathikon_locks` row on MySQL, the single writer on SQLite). Deleting a job frees its fingerprint. `clear_unique_index/1` sets the fingerprint to `NULL` on `:failed` and `:dead` jobs that gave up at or before `now - retention_period`, and a unique insert does the same for its own key, so an old failure stops blocking a matching insert as on Mnesia. The job row is kept. `finished_at` of a failed or dead job is its failure time.
- `insert_jobs/2` writes each chunk with multi-row inserts that skip existing ids (`INSERT ... ON CONFLICT DO NOTHING`, or an id lookup first on MySQL), in statements of at most 2,000 rows. Chunks with uniqueness take a per-job path, with locks taken in sorted order so overlapping chunks cannot deadlock.
- `Kathikon.child_spec/1`, and `config :kathikon, autostart: false`. The `:kathikon` application then starts nothing, and you add `Kathikon` to your supervision tree after the repo.
- `config :kathikon, dispatch: false` stops a node from starting dispatchers, including the one `Kathikon.insert/3` starts on demand. Use it for scripts that only enqueue.
- Optional storage callbacks for batches (`write_batch/1`, `fetch_batch/1`, `list_batches/0`, `open_batch/2`, `close_batch/1`, `start_batch/3`, `record_batch_appended/2`, `record_batch_child_finished/1`) and schedules (`write_schedule/1`, `fetch_schedule/1`, `delete_schedule/1`, `list_schedules/0`). Mnesia implements them with the same behaviour as before.
- The `Kathikon.Storage` facade gained matching `list_batches`, `write_schedule`, `fetch_schedule`, `delete_schedule` and `list_schedules` functions.
- A shared storage contract suite (`Kathikon.StorageContract`) that runs the same 56 tests against Mnesia and Ecto. `KATHIKON_TEST_STORAGE=ecto mix test` runs the whole suite on the Ecto backend, and `KATHIKON_TEST_ADAPTER=postgres|mysql|sqlite` picks the database.
- CI runs Postgres 16 for the test and coverage jobs, and the whole suite on the Ecto backend against PostgreSQL 14 and 16, MySQL 8.0 and 8.4, and SQLite.
- The coverage report covers every database. The MySQL and SQLite jobs export their coverage data, and the Coverage job merges it with the default suite and a run of the whole suite on the Ecto backend on PostgreSQL before posting to Coveralls. The MySQL and SQLite dialects were reported at 0 %. `minimum_coverage` goes from 85 to 94 and applies to the merged report (95.5 % locally).
- `[:kathikon, :storage, :error]` telemetry event, emitted when a dispatcher, the promoter, the pruner or the cron tick cannot reach storage.
- Optional storage callback `c:Kathikon.Storage.prune/2`, the facade `Kathikon.Storage.prune/2`, and `config :kathikon, prune_batch_size: 500`: delete up to a number of prunable jobs in one transaction. Mnesia and the Ecto backend implement it.
- `[:kathikon, :job, :undecodable]` telemetry event and `config :kathikon, undecodable: :skip | :cancel`, for jobs the Ecto backend finds that this node cannot decode (see Fixed).

### Changed

- On the Ecto backend, a single insert that writes nothing (`{:error, :unique}` with `on_conflict: :error`, or `{:error, {:already_exists, id}}`) returns its error without rolling back. Inside the app's own transaction it used to roll back the whole transaction.
- The pruner deletes in batches of `prune_batch_size` (default 500), oldest first, one transaction per batch, for at most 5 seconds per tick. It used to load every prunable job with its payload and delete them one transaction each, on every node at once. On the Ecto backend a batch reads only the columns and skips rows another node's pruner holds (`FOR UPDATE SKIP LOCKED`). A backend without `prune/2` is pruned as before.
- The dispatchers, the promoter, the pruner and the cron tick survive storage errors. A lost connection, a database driver error or a pool timeout is logged and retried with a backoff that doubles up to 30 seconds, instead of crashing the process. A short database outage used to stop the whole `:kathikon` application within seconds. Other exceptions still crash the process.
- A dispatcher keeps the result of a job that finished during an outage and writes it once storage answers, instead of dropping it and leaving the job `running`.
- `Kathikon.Queue` restarts no longer leave a node without dispatchers: a new internal supervisor restarts it together with a starter that starts the configured dispatchers again. Paused queues stay paused.
- Kathikon starts when its database is unreachable, and runs the storage setup again in the background until it succeeds, so a database outage at boot no longer takes down the host's supervisor. Errors a retry cannot fix, such as missing tables, still fail at startup.
- `Kathikon.Scheduler.BuiltIn` reads and writes schedules through the `Kathikon.Storage` facade instead of calling `Kathikon.Storage.Mnesia` directly.
- `ecto_sql` and the drivers `postgrex`, `myxql` and `ecto_sqlite3` are optional dependencies. Your app adds `ecto_sql` and the driver of its database when it uses the Ecto backend. Apps on Mnesia need nothing new.

### Known limitations

- Jobs a node has claimed stay `running` if the node dies before it finishes them. Leases and a lifeline that recovers them are planned for v0.7.0.
- Job args are stored as an Erlang term, so they cannot be queried in SQL or read from another language.
- Pausing a queue applies to the node you pause it on, not the cluster.
- SQLite supports one node and one writer at a time. MariaDB and other Ecto adapters are not supported.
- Not included: Oban.Web parity, Oban's plugin ecosystem, and Oban migration tooling.

### Documentation

- The workers guide says that a cleared fingerprint is never restored: `retry/2` refuses failed and dead jobs, and `retry_dead/2` and `rerun/2` insert a new job that is unique only with `unique:`.
- The deploying guide shows how many transactions Kathikon sends to the database when idle (`nodes × (queues × 1000 / poll_interval + 2 × 1000 / scheduler_interval)`), recommends `poll_interval: 1_000` or more on the Ecto backend, and says how to size `pool_size` (the app's need plus `queues + 2` per node, within the database's connection limit). The default `poll_interval` stays 200 ms for Mnesia.
- The Ecto backend guide has a section on enqueueing in your own transaction (`Repo.transaction/1` and `Ecto.Multi`), with what happens to events, locks and errors before the commit.
- New [Ecto backend guide](docs/guides/ecto-backend.md): install, configuration, migration, supervision order, how claims and uniqueness work, and enqueueing from `mix run` or `eval`.
- Storage, storage and embedding, and configuration guides cover the Ecto backend and the `repo`, `autostart` and `dispatch` keys. Dependency examples and the documentation index target v0.6.0.
- Every public module, type, function and callback has a description, its arguments and options, its return values and errors, and an example. About 310 examples run as doctests. The implementation examples in the `Kathikon.Worker`, `Kathikon.Storage`, `Kathikon.Scheduler.Behaviour` and `Kathikon.Scheduler.Quantum.Scheduler` docs are compiled and run by the test suite.
- The guides, the README, the module reference, the examples and both livebooks were checked against the code. They no longer claim that cron accepts ranges, that `:retryable` jobs can be cancelled, that the `:result` config key has an effect, or that the pruner clears dead jobs.
- The `Kathikon.Worker` docs no longer say that an invalid return leaves a job `:running`. The job fails with `{:invalid_return, value}`. The `Kathikon.Telemetry` docs now say that `attach_default_logger/0` logs every event in `events/0`. `Kathikon.Unique` documents its fields and has doctests.
- `docs/reference/modules.md` is now a map of the modules and no longer repeats the API documentation.
- The examples wait for their jobs to run before they exit. The livebooks were run cell by cell against this version.

### Fixed

- On the Ecto backend, one job whose payload names an atom this node does not have (a worker module removed or added in a rolling deploy, or an atom in args) no longer makes claims, listings and unique inserts for its queue raise `ArgumentError`. A claim leaves such a job `:available` for a node that can decode it, skips it on this node for 10 minutes and reports it once with `[:kathikon, :job, :undecodable]`, or cancels it with `undecodable: :cancel`. Listings show a stub built from the columns, `fetch/1` returns `{:error, :undecodable}`, cancel, discard and promotion work by the columns, and the job still counts as a unique conflict. The guide explains how to keep args and deploys clear of it.
- A cron run fires once when several nodes tick at the same moment. The tick used to read the schedule, insert the job and then write `last_fired_at` with no lock, so two nodes whose ticks overlapped both inserted the run's job. It now inserts the job and records the run in one transaction under the schedule's lock, and a node that waited for the lock finds the run already fired. An insert error rolls the run back, so the next tick tries again. `Kathikon.Cron.update/2` takes the same lock and no longer writes back a stale `last_fired_at`.
- `Kathikon.Storage.delete/1` and the `c:Kathikon.Storage.delete/1` callback are specified as `:ok | {:error, term()}`. `Kathikon.Dashboard.purge_jobs/1` already handled an error result, and the old spec said it could not happen.
- `Kathikon.Batch.on_complete` is typed `{module(), map()}` and `Kathikon.Batch.close/1` no longer leaves a return value unmatched.
- `Kathikon.Storage` doctests are skipped when the suite runs on the Ecto backend, because they assume the default backend.
- `Kathikon.discard_dead/2` discards `:dead` jobs. It used to return `{:error, {:invalid_state, :dead}}` because the state machine had no transition out of `:dead`. `:dead -> :discarded` is now allowed in `Kathikon.Job.StateMachine` and both storage backends, so `Kathikon.Dashboard.discard_job/2` and `discard_jobs/1` handle dead jobs too, and the pruner deletes them after `retention_period`.
- `clear_jobs!/0` in `Kathikon.Storage.Ecto` runs in one transaction and retries when PostgreSQL aborts it with a deadlock against a running dispatcher or pruner.
- Tests that raced the running promoter or dispatchers now pause them or store jobs directly in the state they test. This removes the occasional failures on both backends.
- `insert_jobs/2` on the Ecto backend joins its per-chunk ids and errors once at the end. It used to append them on every chunk, which copied the ids gathered so far each time (about 40 million list cells for 200,000 jobs in chunks of 500).
- The `clear_unique_index/1` docs say a failed or dead job is cleared when it failed at or before the cutoff, which is what both backends do, and no longer say every backend removes entries whose job is gone (only Mnesia keeps such entries).
- A test guards SQLite's timestamp ordering: a claim orders two jobs whose `available_at` differs only in microseconds, one of them on a whole second.

## [0.5.0] - 2026-11-25

### Added

- Job uniqueness: `use Kathikon.Worker, unique: [period:, criteria: fun]` and the `:unique` option of `Kathikon.insert/3`, `insert_many/2` and `schedule/3`.
- `criteria:` is a function of the built `%Kathikon.Job{}` (or a `{module, function}` pair) whose return value is hashed with the worker module. It defaults to `{queue, args}`. The function runs once before storage; a failure returns `{:error, {:unique_key_failed, reason}}`.
- `:states` defaults to `:successful`: in-flight and completed jobs block a duplicate, while failed, dead, cancelled and discarded jobs do not. `:timestamp` (`:inserted_at` or `:scheduled_at`) anchors the period, and `period: :infinity` never expires.
- On conflict, returns `{:ok, existing_job}` by default (`on_conflict: :coalesce`); `on_conflict: :error` returns `{:error, :unique}`.
- An insert-level `unique:` list is merged over the worker's options. `unique: [period: 5]` keeps the worker's criteria; to go back to the default `{queue, args}`, pass `criteria:` explicitly. `unique: nil` uses the worker default and `unique: false` turns uniqueness off.
- A coalesced insert emits `[:kathikon, :job, :coalesced]`, and logs a warning when the existing job is already `:completed`. `insert_many/2` returns a `coalesced:` count.
- Optional storage callbacks `Kathikon.Storage.insert_unique/2` and `clear_unique_index/1`. Mnesia keeps a `:kathikon_unique` fingerprint bag indexed by job id. Rows live until the job is deleted (by `delete/1` or the pruner). Rows of `:failed` and `:dead` jobs, which are never pruned, are cleared once the job is older than `retention_period`: by the pruner on each tick, and by any insert that reads them.
- `Kathikon.Telemetry.events/0` lists every event Kathikon emits.

### Changed

- Invalid `unique:` options raise `ArgumentError`: `unique: true`, unknown keys, unknown states in `states:`, and a missing `:period`.
- `insert_many/2` returns per-index errors instead of raising: `{:invalid_spec, spec}` for a spec that is not `{worker, args}`, `{worker, args, opts}` or a map; `{:invalid_unique, message}` for invalid `unique:` options; `{:invalid_schedule_at, reason}` for a bad `schedule_at`.
- `[:kathikon, :job, :inserted_many]` measurements are now `%{count: written, coalesced: n}`. `count` was the number of returned ids; it is now the number of rows written. With `telemetry: :per_job`, coalesced specs emit `[:kathikon, :job, :coalesced]`.
- `schedule/3` with `at:` or `in:` uses the same pipeline as `insert/3`. It emits `[:kathikon, :job, :inserted]` or `[:kathikon, :job, :coalesced]`, and `[:kathikon, :scheduler, :fired]` only when a new job was written.
- A cron run that hits a unique duplicate is marked fired without a `[:kathikon, :scheduler, :fired]` event, so the next tick does not retry it.
- A unique insert on a backend without `insert_unique/2` returns `{:error, :unique_not_supported}` instead of inserting a duplicate. The `insert_jobs/2` fallback reports it per index and still writes the other jobs.
- A worker that returns a value outside the documented set fails the job with `{:invalid_return, value}`. The job retries as for `{:error, reason}`, and the dispatcher keeps running.
- `rerun/2` and `retry_dead/2` ignore uniqueness by default and carry over `priority` and `max_attempts`. If an explicit `unique:` coalesces into the original job, they return `{:error, :coalesced}`.
- `[:kathikon, :pruner, :tick]` measurements are `%{pruned: n, unique_cleared: m}`.
- Roadmap: uniqueness is v0.5.0. Ecto remains v0.6.0. Leases and lifeline move to v0.7.0. Workflows/DAGs, MongoDB, SQS, dynamic queues, rate limits, and the stable API follow later.

### Known limitations

- Fingerprints use `:erlang.term_to_binary/2` with `[:deterministic]`, which is stable within one OTP release. They are identical on OTP 27, 28 and 29, but a future OTP release may change them. After such a change, jobs inserted before the upgrade do not coalesce with jobs inserted after it.

### Documentation

- Workers guide covers uniqueness and every worker return value. New deploying guide. Dependency examples and the documentation index target v0.5.0.
- `examples/unique_jobs.exs` and a unique jobs section in `livebooks/kathikon_demo.livemd`.

## [0.4.0] - 2026-10-09

### Added

- `Kathikon.insert_many/2` — chunked enqueue of independent jobs, with partial success and one `[:kathikon, :job, :inserted_many]` event per chunk. No `:inserted` history row unless `history: true`.
- `Kathikon.Storage.insert_jobs/2` — optional bulk-write callback. Mnesia commits one transaction per chunk. Backends that omit it fall back to `insert/1`.
- `config :kathikon, :insert_many_chunk_size` — default chunk size of 500.
- `Kathikon.Batch.open/2`, `append/2`, and `close/1` — stream map/reduce children (for example a crawler) through `insert_jobs/2`. The parent stays `:running` until `close/1` seals `expected_count`. `start/3` is open, one append, and close.
- `docs/guides/bulk-enqueue.md`, `examples/bulk_enqueue.exs`, `examples/benchmark_bulk_enqueue.exs`, and a bulk import section in `livebooks/kathikon_demo.livemd`.

### Changed

- Roadmap: bulk enqueue is v0.4.0. Workflows and DAGs move to v0.5.0, Ecto to v0.6.0, MongoDB to v0.7.0, SQS to v0.8.0, and distributed coordination to v0.9.0. Uniqueness, dynamic queues, rate limits, and the stable API are v1.0.0.

### Documentation

- Dependency examples and the documentation index now target v0.4.0.

## [0.3.0] - 2026-09-23

### Added

- `Kathikon.LiveDashboard.Page` — optional Phoenix LiveDashboard tab for queue health and control. Compiled only when `phoenix_live_dashboard` is available.
- Operator controls on that tab: pause or resume all queues, pause or resume one queue, cancel cancellable jobs, filter and search the job list, retry a job, and page the job table after 50 rows.
- `docs/guides/live-dashboard.md` — how to register the tab in a Phoenix router, including `allow_destructive_actions: true`.
- Phoenix Playground demo at `examples/live_dashboard_ops.exs` and `livebooks/live_dashboard.livemd`.

### Documentation

- Guides sidebar is one section. The former v0.2.0 extras group is merged into Guides, with Quick start first.
- Dependency examples and the documentation index now target v0.3.0.

## [0.2.1] - 2026-06-24

### Added

- `Kathikon.Dashboard` — operations facade for queue summaries, paginated job lists, job drill-down, bulk cancel/retry/rerun/discard/purge, and `actions_for_state/1` for UIs.
- `Kathikon.Dashboard.RPC` — whitelisted remote calls over Erlang distribution.
- `mix kathikon.ops` — terminal CLI for inspect and control (`summary`, `jobs`, `show`, `pause`, `resume`, `cancel`, `retry`, `rerun`, `purge`, `prune`).
- `Storage.list_jobs_page/1` — storage-level pagination for dashboard job lists.
- Public `@doc` for `Kathikon.pause_queue/1`, `resume_queue/1`, and `queue_status/1`.
- Public `Kathikon.Report.count_by_state/1` for shared state counting.
- `docs/dashboard_spec.md` — operator UI layout, state tabs, and Dashboard API mapping.
- Expanded dashboard, ops, RPC, cron expression, and queue test coverage.

### Fixed

- `Kathikon.Dashboard.RPC.call/4` no longer double-wraps `{:ok, result}` tuples from remote nodes (fixes `mix kathikon.ops --node … summary`).
- `Dashboard.queue_summary/1` extends `Kathikon.Report` and includes queues present in storage but not in config.
- `Dashboard.pause_all/1` and `resume_all/1` operate on all known queues (storage + config).
- `Dashboard.purge_jobs/1` returns per-job delete failures in `errors`.
- Running jobs no longer expose `:discard` in `actions_for_state/1`.
- `mix kathikon.ops` validates missing job IDs, negative pagination, and unknown state tabs.

### Documentation

- Management API guide expanded with Dashboard and remote ops examples.
- Module reference and documentation index updated for v0.2.1.
- `Kathikon.Dashboard` included in ExDoc module grouping.

## [0.2.0] - 2026-06-23

First feature release after Phase 1. Storage behaviour, formal job state machine, cron scheduling, timezone support, batches, reporting, management APIs, and expanded test coverage. See the [v0.2.0 release on GitHub](https://github.com/AnimaLogica/kathikon/releases/tag/v0.2.0).
