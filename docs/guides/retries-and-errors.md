# Retries and errors

A failed attempt is retried with a growing delay until `max_attempts` is used up. The job then becomes `:dead`, the dead-letter state.

To defer a job without counting a failure, return `{:sleep, seconds}` from `perform/1`. See [Workers](workers.md).

## Triggering a retry

Return `{:error, reason}` (or `{:retry, reason}`, which behaves the same) from `perform/1`:

```elixir
def perform(%Kathikon.Job{args: %{"url" => url}}) do
  case MyApp.Http.get(url) do
    {:ok, %{status: 200}} -> :ok
    {:ok, %{status: code}} -> {:error, {:http, code}}
    {:error, reason} -> {:error, reason}
  end
end
```

A raise, a throw or an exit inside `perform/1` counts as a failed attempt too.

## Backoff

`Kathikon.Job.backoff_seconds/1` gives the delay after a failed attempt. The delay is `attempt * attempt * 5` seconds, capped at 86,400 (one day).

| Failed attempt | Delay (seconds) |
|----------------|-----------------|
| 1 | 5 |
| 2 | 20 |
| 3 | 45 |
| 4 | 80 |
| n | `min(n * n * 5, 86_400)` |

After a failure the job becomes `:retryable` and `available_at` is set to now plus the delay. A dispatcher claims it once `available_at` has passed.

```elixir
Kathikon.Job.backoff_seconds(1)  # 5
Kathikon.Job.backoff_seconds(3)  # 45
```

## max_attempts

The default is `20`, from `config :kathikon, max_attempts: 20`. Override it per job:

```elixir
Kathikon.insert(MyApp.FlakyWorker, %{}, max_attempts: 3)
```

An attempt that fails when `attempts` has reached `max_attempts` ends the job:

```
:running -> {:error, _} -> :retryable -> ... -> :running -> {:error, _} -> :dead
```

## Dead jobs

```elixir
{:ok, dead} = Kathikon.dead_jobs()
{:ok, dead} = Kathikon.dead_jobs(queue: :emails)

# Insert a new job with the same worker and args. The dead job stays :dead.
{:ok, rerun} = Kathikon.retry_dead(job_id)
```

When a dead job will not be retried, discard it. The pruner deletes discarded jobs
after `retention_period` but keeps `:dead` jobs forever:

```elixir
{:ok, discarded} = Kathikon.discard_dead(job_id, :obsolete)
discarded.state  # :discarded
```

## Error history

Each failed attempt appends an entry to `job.errors`. Read the entries with `Kathikon.errors/1`:

```elixir
{:ok, errors} = Kathikon.errors(job_id)

# [
#   %{
#     attempt: 1,
#     at: "2026-06-17T12:00:00.000000Z",
#     reason: ":timeout"
#   }
# ]
```

`reason` is the `inspect/2` string of the error term. `job.last_error` holds the most recent reason.

## Discarded jobs

A worker returns `{:discard, reason}` when a retry cannot help. The job becomes
`:discarded` at once. No error entry is added and `attempts` does not change. The pruner removes discarded jobs after `retention_period`. See [Configuration](configuration.md).

## Exceptions

A raised exception is caught and counted as a failed attempt:

```elixir
def perform(_job), do: raise("unexpected nil")
# reason: {:exception, %RuntimeError{message: "unexpected nil"}, stacktrace}
```

A throw becomes `{:throw, value}` and an exit becomes `{:exit, reason}`.

## Jobs orphaned by a crash

If the node stops while a job is `:running` or `:claimed`, the job keeps that state. `Kathikon.Lifeline` is a placeholder and recovers nothing today. Retry or discard such jobs by hand, and design workers to tolerate a repeat run.

## Telemetry

| Event | When |
|-------|------|
| `[:kathikon, :job, :retry]` | An attempt failed and the job is `:retryable` |
| `[:kathikon, :job, :dead]` | The last attempt failed and the job is `:dead` |
| `[:kathikon, :job, :failed]` | Emitted right after `:dead` |
| `[:kathikon, :job, :discard]` | The worker returned `{:discard, reason}` |
| `[:kathikon, :job, :completed]` | The job succeeded |

See [Telemetry and observability](telemetry-and-observability.md) for measurements and metadata.

## Related

- [Workers](workers.md)
- [Telemetry and observability](telemetry-and-observability.md)
