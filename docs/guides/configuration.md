# Configuration

All options are set under `config :kathikon, ...`.

Requires `config :elixir, :time_zone_database, Tzdata.TimeZoneDatabase` when using `:timezone` or cron scheduling.

## Full example

```elixir
# config/config.exs
config :elixir, :time_zone_database, Tzdata.TimeZoneDatabase

config :kathikon,
  queues: [
    default: [concurrency: 10],
    emails: [concurrency: 5],
    reports: [concurrency: 2]
  ],
  poll_interval: 200,
  scheduler_interval: 1_000,
  prune_interval: 60_000,
  retention_period: :timer.hours(24 * 7),
  max_attempts: 20,
  insert_many_chunk_size: 500,
  timezone: "Etc/UTC",
  mnesia_copies: :auto,
  storage_backend: Kathikon.Storage.Mnesia,
  scheduler: Kathikon.Scheduler.BuiltIn,
  cron_tick: true
```

## Options reference

| Key | Default | Description |
|-----|---------|-------------|
| `:queues` | `[default: [concurrency: 10]]` | Queue names and per-queue options |
| `:poll_interval` | `200` | Dispatcher poll period (ms), for every queue. Use `1_000` or more on the Ecto backend |
| `:scheduler_interval` | `1000` | Scheduler tick period (ms) |
| `:prune_interval` | `60000` | Pruner tick period (ms) |
| `:retention_period` | `604800000` (7 days) | How long the pruner keeps terminal jobs (ms) |
| `:prune_batch_size` | `500` | Jobs the pruner deletes per transaction. It deletes batches for up to 5 seconds per tick |
| `:max_attempts` | `20` | Default retry limit for new jobs |
| `:insert_many_chunk_size` | `500` | Jobs per `insert_many/2` storage transaction |
| `:timezone` | `"Etc/UTC"` | IANA zone for cron and naive `schedule_at` |
| `:mnesia_copies` | `:auto` | Mnesia table storage: `:ram`, `:disc` or `:auto` |
| `:storage_backend` | `Kathikon.Storage.Mnesia` | Storage behaviour implementation (`Kathikon.Storage.Ecto` for PostgreSQL, MySQL or SQLite) |
| `:repo` | none | Ecto repo used by `Kathikon.Storage.Ecto` |
| `:autostart` | `true` | Start Kathikon with the `:kathikon` application. Set `false` and add `Kathikon` to your supervision tree after the repo |
| `:dispatch` | `true` | Run queue dispatchers on this node. Set `false` for scripts that only enqueue |
| `:undecodable` | `:skip` | Ecto backend: what a claim does with a job this node cannot decode, `:skip` or `:cancel`. See [Args and rolling deploys](ecto-backend.md#args-and-rolling-deploys) |
| `:scheduler` | `Kathikon.Scheduler.BuiltIn` | Scheduler adapter module |
| `:cron_tick` | `true` | Start `Kathikon.Scheduler.BuiltIn.Tick`. Set `false` in tests |
| `:quantum_scheduler` | none | Quantum scheduler module when `:scheduler` is `Kathikon.Scheduler.Quantum` |
| `:result` | `:store` | Has no effect. Kathikon does not read it. Choose per job with the `:result` option of `Kathikon.insert/3` |

### Queue options

Each queue entry is a keyword list:

```elixir
[concurrency: 10]   # the most jobs the queue runs at once
```

Access at runtime:

```elixir
Kathikon.Config.queue_names()       # [:default, :emails, ...]
Kathikon.Config.concurrency(:emails) # 5
Kathikon.Config.queue_config(:emails)
```

### mnesia_copies

| Value | Behaviour |
|-------|-----------|
| `:auto` | `ram` on `nonode@nohost` and Livebook nodes; `disc` on other named nodes |
| `:ram` | In-memory tables. Use in development, tests and Livebook. |
| `:disc` | Tables on disk. Use on named production nodes. |

```elixir
# Livebook / local scripts
config :kathikon, mnesia_copies: :ram
```

## Environment-specific overrides

```elixir
# config/test.exs
import Config

config :kathikon,
  poll_interval: 50,
  scheduler_interval: 50,
  retention_period: 1,
  max_attempts: 3,
  queues: [default: [concurrency: 10], priority: [concurrency: 1]]
```

## Ecto backend

```elixir
config :kathikon,
  storage_backend: Kathikon.Storage.Ecto,
  repo: MyApp.Repo,
  autostart: false
```

See the [Ecto backend guide](ecto-backend.md) for the migration and the supervision order.

On a database, each dispatcher runs a claim transaction every `poll_interval`, even when its queue is empty. Set `poll_interval: 1_000` or more, and size the repo's `pool_size` for Kathikon as well as your app. See [Set the poll interval and size the connection pool](deploying.md#2-set-the-poll-interval-and-size-the-connection-pool).

`undecodable` (default `:skip`) decides what a claim does with a job this node cannot decode, for example one whose worker module only exists in another release: `:skip` leaves it for another node, `:cancel` cancels it. See [Args and rolling deploys](ecto-backend.md#args-and-rolling-deploys).

## Reading config in code

```elixir
Kathikon.Config.poll_interval()
Kathikon.Config.retention_period()
Kathikon.Config.mnesia_copies()
```

A dispatcher reads `:poll_interval` and its queue's `:concurrency` when it starts, and the pruner and scheduler processes read their intervals when they start. Change these in config before Kathikon starts.

## Related

- [Storage & embedding](storage-and-embedding.md)
- [Ecto backend](ecto-backend.md)
- `Kathikon.Config`
