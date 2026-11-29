# Quantum adapter

Quantum owns the clock. Kathikon owns the durable work.

`Kathikon.Scheduler.Quantum` is an optional adapter. When Quantum fires a recurring schedule, the adapter inserts a normal Kathikon job with `Kathikon.insert/3`. The job then runs, retries and is recorded like any other job.

## Setup

```elixir
# mix.exs
{:kathikon, "~> 0.6.0"},
{:quantum, "~> 3.5"}
```

Define a Quantum scheduler and a Kathikon wrapper for it. `Kathikon.Scheduler.Quantum.Scheduler` shows the full wrapper module:

```elixir
defmodule MyApp.KathikonScheduler do
  use Quantum, otp_app: :my_app
end
```

```elixir
config :kathikon,
  scheduler: Kathikon.Scheduler.Quantum,
  quantum_scheduler: MyApp.KathikonScheduler
```

Add the Quantum scheduler to your supervision tree.

## Behavior

- Cron expressions are checked with `Kathikon.Cron.Expression` before they reach Quantum. Only its subset is accepted: five fields, each `*` or one integer. Ranges, steps and lists are rejected.
- One-time jobs (`:at`, `:in`) do not use Quantum. The built-in scheduler handles them.
- A schedule runs on one node.
- `config :kathikon, cron_tick: false` has no effect on Quantum schedules. `Kathikon.Scheduler.BuiltIn.Tick` is not involved.
- `update_schedule/2` changes only the cron expression.
- The schedule maps returned by `fetch_schedule/1` and `list_schedules/1` carry the id, the cron expression and the state, not the worker or args.
- Schedule ids are Quantum job names. `Kathikon.Cron` functions accept only string ids, so use `Kathikon.Scheduler` functions with atom names.

## What Quantum does not own

Job storage, retries, history, the dead-letter state, batches and reporting stay in Kathikon.

## Errors

When the adapter is configured but cannot work, schedule functions return:

- `{:error, :quantum_not_available}` when the `:quantum` dependency is not loaded.
- `{:error, :quantum_scheduler_not_configured}` when `quantum_scheduler` is not set.
- `{:error, :quantum_scheduler_not_loaded}` when the configured module cannot be loaded.

## Related

- `Kathikon.Scheduler.Quantum`
- `Kathikon.Scheduler.Quantum.Scheduler`
- [Scheduling](guides/scheduling.md)
