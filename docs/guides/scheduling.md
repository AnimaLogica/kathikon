# Scheduling

Delay job execution with `schedule_in` or `schedule_at`. Scheduled jobs start in the `:scheduled` state until the scheduler promotes them to `:available`.

## schedule_in: a relative delay

Run a job N seconds from now:

```elixir
{:ok, job} =
  Kathikon.insert(MyApp.Workers.SendDigest, %{"user_id" => "42"},
    schedule_in: 3600   # one hour
  )

job.state         # :scheduled
job.scheduled_at  # ~1 hour from insert time
```

## Time zone

Kathikon stores all timestamps in UTC. A time zone other than UTC needs a time zone database:

```elixir
# config/config.exs
config :elixir, :time_zone_database, Tzdata.TimeZoneDatabase

config :kathikon, timezone: "America/New_York"
```

The configured time zone affects:

- Cron expressions and presets. `@daily` is local midnight.
- `:schedule_at` given as a `NaiveDateTime`, read as wall-clock time in that zone.
- The `:at` option of `Kathikon.Scheduler.schedule/3`, with the same rule.

`:schedule_in` is a duration and does not depend on the time zone.

## schedule_at: an absolute time

Run at a given time. A `NaiveDateTime` is read in the configured time zone. A `DateTime` keeps its own zone:

```elixir
# Wall clock in the configured time zone, for example America/New_York
{:ok, job} =
  Kathikon.insert(MyApp.Workers.SendReminder, %{"user_id" => "42"},
    schedule_at: ~N[2026-12-25 09:00:00]
  )

# An explicit UTC time
{:ok, job} =
  Kathikon.insert(MyApp.Workers.SendReminder, %{"user_id" => "42"},
    schedule_at: ~U[2026-12-25 14:00:00Z]
  )
```

A `:schedule_at` in the past starts the job as `:available`. If you give both `:schedule_at` and `:schedule_in`, `:schedule_at` wins.

## How promotion works

`Kathikon.Scheduler.Promoter` ticks every `scheduler_interval` ms (default `1000`). On each tick it calls `Kathikon.Storage.promote_scheduled/1`, which in one storage transaction:

1. Finds every `:scheduled` job with `scheduled_at <= now`.
2. Sets `state: :available` and `available_at: now` on each.
3. Returns the number promoted.

Promoting all due jobs at once keeps jobs that become due together from being claimed one by one in priority order before their peers are ready.

## Inspecting scheduled jobs

```elixir
{:ok, job} = Kathikon.fetch(job_id)
job.state  # :scheduled until promotion

# After scheduler tick:
{:ok, job} = Kathikon.fetch(job_id)
job.state  # :available
```

## Scheduling + priority

```elixir
# VIP digest runs before standard digest when both become due together
Kathikon.insert(VipDigestWorker, %{}, schedule_in: 60, priority: 10, queue: :email)
Kathikon.insert(DigestWorker, %{}, schedule_in: 60, priority: 1, queue: :email)
```

## Cancelling scheduled jobs

Scheduled jobs can be cancelled before they run:

```elixir
{:ok, _} = Kathikon.cancel(job.id)
```

See [Cancellation](cancellation.md).

## Configuration

```elixir
config :kathikon, scheduler_interval: 1_000   # ms between promotion ticks
```

A lower value cuts the delay between a job's due time and its promotion. A higher value cuts load on the storage backend. A job can start up to one interval late.

## Recurring cron

Register jobs that run on a cron schedule. Schedules are stored in the storage backend and checked every `scheduler_interval` ms by `Kathikon.Scheduler.BuiltIn.Tick`.

```elixir
{:ok, id} =
  Kathikon.Cron.insert(MyApp.Workers.SendReminder, %{"user_id" => "42"},
    cron: "@daily",
    queue: :email
  )
```

Preset macros: `@hourly`, `@daily`, `@midnight`, `@weekly`, `@monthly`, `@yearly`, `@annually`.
All presets use the configured `timezone` (e.g. `@daily` = local midnight).

When an expression matches, the tick inserts a normal Kathikon job. A schedule fires at most once per minute.

### Update at runtime

Change the cron expression (or worker, args, queue) without restarting:

```elixir
{:ok, schedule} = Kathikon.Cron.update(id, cron: "0 10 * * *")
```

Updating `:cron` resets the last-fired timestamp so the new schedule can match
on the next tick.

### Cancel and inspect

```elixir
{:ok, schedule} = Kathikon.Cron.fetch(id)
{:ok, schedules} = Kathikon.Cron.list()
:ok = Kathikon.Cron.cancel(id)
```

## Cron limits

The built-in parser reads five fields (`minute hour day-of-month month day-of-week`). Each field is `*` or one integer. Ranges (`1-5`), steps (`*/15`), lists (`1,15`), names (`MON`) and per-schedule time zones are not supported, and such an expression returns `{:error, :invalid_cron}`. All five fields must match, which differs from Vixie cron. `Kathikon.Cron.Expression` has the details, including daylight saving behavior.

The optional [Quantum adapter](../quantum_adapter.md) checks expressions with the same parser.

## Cron on several nodes

Every node runs the cron tick. Each run of a schedule still fires once: the tick inserts the job and records the run in one transaction while it holds a lock on the schedule, so a node that ticks at the same moment waits and then finds the run already fired. If the insert fails, the whole run is rolled back and the next tick tries again. Changing a schedule with `Kathikon.Cron.update/2` takes the same lock. This holds on Mnesia and on every database of the Ecto backend. A custom storage backend gets it by implementing `c:Kathikon.Storage.lock_schedule/2`.

## Related

- `Kathikon.Scheduler.Promoter`
- [Cancellation](cancellation.md)
