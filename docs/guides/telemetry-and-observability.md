# Telemetry and observability

Kathikon emits [`:telemetry`](https://hexdocs.pm/telemetry) events for job, batch and runtime activity. Every event name starts with `:kathikon`. `Kathikon.Telemetry` documents each event with its measurements and metadata.

## Job events

Most job events carry the same metadata: `:queue`, `:job_id`, `:worker`, `:state`, `:attempt` and `:node`.

| Event | Emitted when | Measurements |
|-------|--------------|--------------|
| `[:kathikon, :job, :inserted]` | `insert/3` wrote a job | `%{}` |
| `[:kathikon, :job, :inserted_many]` | `insert_many/2` committed a chunk | `%{count: written, coalesced: n}` |
| `[:kathikon, :job, :coalesced]` | A unique insert matched an existing job and wrote nothing | `%{count: 1}` |
| `[:kathikon, :job, :claimed]` | A job was claimed | `%{}` |
| `[:kathikon, :job, :started]` | The claimed job moved to `:running` | `%{}` |
| `[:kathikon, :job, :completed]` | `perform/1` returned `:ok` or `{:ok, value}` | `%{duration: d}` |
| `[:kathikon, :job, :stop]` | Right after `:completed`. Metadata adds `result: :ok` | `%{duration: d}` |
| `[:kathikon, :job, :sleep]` | `perform/1` returned `{:sleep, seconds}` | `%{duration: d}` |
| `[:kathikon, :job, :retry]` | An attempt failed and the job is `:retryable` | `%{duration: d}` |
| `[:kathikon, :job, :retried]` | Same moment as `:retry`. Also emitted by `Kathikon.retry/2` | `%{duration: d}` or `%{}` |
| `[:kathikon, :job, :dead]` | The last attempt failed and the job is `:dead` | `%{duration: d}` |
| `[:kathikon, :job, :failed]` | Right after `:dead` | `%{duration: d}` |
| `[:kathikon, :job, :discard]` | `perform/1` returned `{:discard, reason}` | `%{duration: d}` |
| `[:kathikon, :job, :cancel]` | `Kathikon.cancel/2` cancelled a job | `%{}` |
| `[:kathikon, :job, :prune]` | The pruner deleted a terminal job | `%{}` |
| `[:kathikon, :job, :undecodable]` | A claim on the Ecto backend found a job this node cannot decode, see [Args and rolling deploys](ecto-backend.md#args-and-rolling-deploys). Once per job per node. Metadata: `:job_id`, `:queue`, `:worker` (a string), `:state`, `:node` and `:action` (`:skipped` or `:cancelled`) | `%{count: 1}` |

`:duration` is in native time units. Convert it with `System.convert_time_unit(duration, :native, :millisecond)`.

The `:coalesced` event adds `:submitted_queue`, the queue of the rejected insert. With `telemetry: :per_job`, `insert_many/2` emits `:inserted` for each job, with only `:job_id`, `:queue`, `:worker` and `:state`.

## Batch events

| Event | Emitted when | Measurements | Metadata |
|-------|--------------|--------------|----------|
| `[:kathikon, :batch, :started]` | A batch started | `%{children: n}` | `:batch_id`, `:parent_job_id` |
| `[:kathikon, :batch, :completed]` | A batch finished with all children successful | `%{success_count: n}` | `:batch_id`, `:parent_job_id` |

## Runtime events

| Event | Emitted when | Measurements | Metadata |
|-------|--------------|--------------|----------|
| `[:kathikon, :scheduler, :tick]` | The promoter made due `:scheduled` jobs `:available` | `%{promoted: n}` | `%{}` |
| `[:kathikon, :scheduler, :cron_tick]` | The cron tick fired at least one schedule | `%{fired: n}` | `%{}` |
| `[:kathikon, :scheduler, :fired]` | A one-time or cron schedule inserted a job | `%{count: 1}` | `:worker`, `:job_id`, and `:queue` or `:schedule_id` |
| `[:kathikon, :pruner, :tick]` | The pruner deleted at least one job | `%{pruned: n}` | `%{}` |
| `[:kathikon, :dispatcher, :poll]` | A dispatcher claimed a job on a poll | `%{count: 1}` | `:queue`, `:job_id` |
| `[:kathikon, :storage, :error]` | A dispatcher, the promoter, the pruner or the cron tick could not reach storage. The process waits longer before its next attempt, see [Ride out database outages](deploying.md#9-ride-out-database-outages) | `%{count: 1}` | `:operation` (`:claim`, `:job_result`, `:batch_child_finished`, `:promote`, `:prune` or `:cron_tick`), `:error` (the exception, or `{:exit, reason}`), `:node` |

## Default logger

```elixir
# config/dev.exs, or in IEx
Kathikon.Telemetry.attach_default_logger()
```

It logs every event of `Kathikon.Telemetry.events/0` at the `:info` level, for development and debugging:

```
[kathikon] kathikon.job.stop queue=default job=abc... %{duration: 45000} %{result: :ok, ...}
```

## Custom handler

```elixir
defmodule MyApp.KathikonMetrics do
  def handle_event([:kathikon, :job, kind], measurements, metadata, _config) do
    MyApp.Metrics.increment("kathikon.job.#{kind}", tags: [queue: metadata.queue])

    if duration = measurements[:duration] do
      ms = System.convert_time_unit(duration, :native, :millisecond)
      MyApp.Metrics.timing("kathikon.job.duration", ms)
    end
  end
end

:telemetry.attach_many(
  "my-app-kathikon",
  [[:kathikon, :job, :completed], [:kathikon, :job, :dead], [:kathikon, :job, :discard]],
  &MyApp.KathikonMetrics.handle_event/4,
  nil
)
```

A handler runs in the process that emitted the event. For job events that is the dispatcher, so keep handlers fast.

## Handler in tests

```elixir
test "emits insert telemetry" do
  ref = :telemetry_test.attach_event_handlers(self(), [[:kathikon, :job, :inserted]])

  {:ok, _} = Kathikon.insert(MyWorker, %{})

  assert_receive {[:kathikon, :job, :inserted], ^ref, %{}, metadata}
  assert metadata.queue == :default
end
```

## Inspecting jobs

Reading the whole table is for tests, debugging and small reports:

```elixir
Kathikon.all()           # every job in storage
Kathikon.fetch(job_id)   # one job
Kathikon.status(job_id)  # the job, its state and its history count
Kathikon.history(job_id) # the history events of a job
```

For operations use `Kathikon.Report` and `Kathikon.Dashboard`, or the Phoenix LiveDashboard page. See [Live dashboard](live-dashboard.md) and the [reporting](../reporting.md) notes.

## Related

- `Kathikon.Telemetry`
- [Module reference](../reference/modules.md)
