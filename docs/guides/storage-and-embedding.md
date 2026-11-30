# Storage and embedding

Kathikon keeps jobs in Mnesia by default, through `Kathikon.Storage` and `Kathikon.Storage.Mnesia`. For a shared PostgreSQL or MySQL database (or SQLite on one node), use `Kathikon.Storage.Ecto`. That backend needs a running repo, so you set `autostart: false` and start Kathikon yourself after the repo. See the [Ecto backend guide](ecto-backend.md).

## Automatic startup

When Kathikon is a dependency, `Kathikon.Application` starts it on boot. It:

1. Calls `Kathikon.Storage.setup/0`. For Mnesia this creates the schema and tables. For Ecto it checks that the repo is running and the tables exist. If the database cannot be reached, Kathikon starts anyway and runs the setup again in the background (see [Ride out database outages](deploying.md#9-ride-out-database-outages)).
2. Starts the registry, the queue pause control, the queue supervisor, the scheduler promoter and tick, and the pruner.
3. Starts a dispatcher for each configured queue, with `Kathikon.Queue.start_configured/0`. This runs again whenever the queue supervisor restarts.

A standard Phoenix or Mix release needs no manual Mnesia setup.

With `config :kathikon, autostart: false` the application starts nothing. Add `Kathikon` to your own supervision tree instead:

```elixir
children = [MyApp.Repo, Kathikon]
```

`Kathikon.child_spec/1` does the same work as the application.

## Manual embedding

To start Kathikon outside its application, in a script, a Livebook or a test:

```elixir
Application.put_env(:kathikon, :mnesia_copies, :ram)

{:ok, _} = Application.ensure_all_started(:kathikon)
```

## Livebook

A Livebook node is named but has no Mnesia disc directory, so use RAM copies:

```elixir
Mix.install(
  [{:kathikon, "~> 0.6.0"}],
  config: [kathikon: [mnesia_copies: :ram, poll_interval: 150]]
)
```

See the [interactive demo](../../livebooks/kathikon_demo.livemd).

## Test helpers

```elixir
# Clear jobs between integration tests.
:ok = Kathikon.Storage.clear_jobs!()
```

`clear_jobs!/0` and `reset!/0` are meant for tests. Do not call them in production.

Kathikon's own test suite uses Mox to replace the storage backend: `Kathikon.TestSupport.use_mock_storage!/1` scopes a mock to one test process, and a runtime process takes a `storage:` option at `start_link/1`. Both helpers live in `test/support` of the Kathikon repository and are not part of the package. To do the same, define a Mox mock for the `Kathikon.Storage` behaviour in your tests.

Do not change the global `storage_backend` in tests. The scheduler, the pruner and the dispatchers use the backend that was configured when Kathikon started.

## Storage facade

`Kathikon.Storage` calls the configured backend. These are the main functions:

| Function | Purpose |
|----------|---------|
| `setup/0` | Create or check the schema and tables |
| `insert/1`, `update/1`, `fetch/1` | Job reads and writes |
| `claim/2`, `claim_job/2`, `claim_available_jobs/3` | Atomic claim of jobs |
| `promote_scheduled/1` | Make due `:scheduled` jobs `:available` |
| `prunable_jobs/1`, `delete/1` | Pruner support |
| `all/0` | List every job |

Application code uses `Kathikon.insert/3` and the other `Kathikon` functions rather than `Kathikon.Storage`. The `Kathikon.Storage` moduledoc lists every callback and says which are optional.

## Choosing a backend

```elixir
config :kathikon, storage_backend: Kathikon.Storage.Mnesia
```

```elixir
config :kathikon,
  storage_backend: Kathikon.Storage.Ecto,
  repo: MyApp.Repo,
  autostart: false
```

Two backends ship: `Kathikon.Storage.Mnesia` (default) and `Kathikon.Storage.Ecto`. Both implement the optional `insert_jobs/2` callback that `insert_many/2` and `Kathikon.Batch.append/2` use for chunked writes. A third-party backend implements the `Kathikon.Storage` behaviour. A backend that skips `insert_jobs/2` gets one `insert/1` per plain job and one `insert_unique/2` per unique job. A backend without `insert_unique/2` returns `{:error, :unique_not_supported}` for a unique job.

## Mnesia tables

| Table | Contents |
|-------|----------|
| `:kathikon_jobs` | Job records, keyed by id |
| `:kathikon_history` | Lifecycle events |
| `:kathikon_batches` | Batch coordination records |
| `:kathikon_schedules` | Built-in cron schedule registrations |
| `:kathikon_unique` | Uniqueness fingerprint to job id (a bag) |

The Ecto backend uses `kathikon_jobs`, `kathikon_history`, `kathikon_batches`, `kathikon_schedules` and `kathikon_meta` tables that your migration creates. See the [Ecto backend guide](ecto-backend.md).

Queue configuration lives in `config :kathikon, queues:` (`Kathikon.Config`), not in storage.

## Related

- [Ecto backend](ecto-backend.md): database setup, migration and enqueueing from scripts
- [Configuration](configuration.md): `mnesia_copies`, `storage_backend`, `repo`, `autostart` and `dispatch`
- `Kathikon.Storage`
