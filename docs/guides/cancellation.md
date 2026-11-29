# Cancellation

`Kathikon.cancel/2` stops a job that has not started running.

## API

```elixir
{:ok, cancelled} = Kathikon.cancel(job_id)
cancelled.state        # :cancelled
cancelled.cancelled_at # when the job was cancelled
```

The optional second argument is a reason. It is recorded in the metadata of the
`:cancelled` history event:

```elixir
{:ok, _} = Kathikon.cancel(job_id, :user_requested)
{:ok, events} = Kathikon.history(job_id)
List.last(events).metadata.reason  # :user_requested
```

## Cancellable states

| State | Result of `cancel/2` |
|-------|----------------------|
| `:scheduled` | `{:ok, job}` |
| `:available` | `{:ok, job}` |
| `:claimed` | `{:ok, job}` |
| `:running` | `{:error, :executing}`. A running job is not interrupted. |
| `:retryable` | `{:error, {:invalid_transition, :retryable, :cancelled}}` |
| `:failed` | `{:error, {:invalid_transition, :failed, :cancelled}}` |
| `:waiting_for_children` | `{:error, {:invalid_transition, :waiting_for_children, :cancelled}}` |
| `:dead` | `{:error, {:invalid_state, :dead}}` |
| `:completed` | `{:error, {:invalid_state, :completed}}` |
| `:cancelled` | `{:error, {:invalid_state, :cancelled}}` |
| `:discarded` | `{:error, {:invalid_state, :discarded}}` |

An unknown id returns `{:error, :not_found}`.

A job in `:running` finishes even if you want it cancelled. Keep workers short, or
have a long worker check for a stop signal of its own.

## Example: cancel a scheduled newsletter

```elixir
{:ok, job} =
  Kathikon.insert(MyApp.NewsletterWorker, %{"list" => "monthly"},
    schedule_in: 86_400
  )

# The user unsubscribes before the send.
{:ok, cancelled} = Kathikon.cancel(job.id)
```

## Example: cancel twice

```elixir
{:ok, %Kathikon.Job{state: :cancelled}} = Kathikon.cancel(job_id)
{:error, {:invalid_state, :cancelled}} = Kathikon.cancel(job_id)
```

## Pruning

A cancelled job is terminal. The pruner deletes it after `retention_period`.

## Telemetry

`[:kathikon, :job, :cancel]`. See [Telemetry and observability](telemetry-and-observability.md).

## Related

- [Scheduling](scheduling.md)
- `Kathikon.cancel/2`
