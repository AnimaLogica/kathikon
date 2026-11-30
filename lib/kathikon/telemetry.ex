defmodule Kathikon.Telemetry do
  @moduledoc """
  The `:telemetry` events Kathikon emits, and a default logger for them.

  Every event name starts with `:kathikon`. Attach handlers with
  `:telemetry.attach/4` or `:telemetry.attach_many/4`. A handler receives
  `(event_name, measurements, metadata, config)`.

  `duration` values are in native time units. Convert them with
  `System.convert_time_unit(duration, :native, :millisecond)`.

  ## Job events

  Metadata keys that several events share, called the *job metadata* below:
  `:queue`, `:job_id`, `:worker`, `:state`, `:attempt` and `:node`.

  | Event | Emitted when | Measurements | Metadata |
  |-------|--------------|--------------|----------|
  | `[:kathikon, :job, :inserted]` | `Kathikon.insert/3` wrote a job. On the Ecto backend inside your own transaction, it fires at the insert, before the commit, and also when the transaction rolls back. | `%{}` | Job metadata. `:state` is `:available` or `:scheduled`, `:attempt` is `0`. |
  | `[:kathikon, :job, :inserted]` | `Kathikon.insert_many/2` with `telemetry: :per_job` wrote a job. | `%{}` | `:job_id`, `:queue`, `:worker`, `:state` only. |
  | `[:kathikon, :job, :inserted_many]` | `Kathikon.insert_many/2` committed a chunk. | `%{count: n}`, the ids returned for the chunk, coalesced ones included. | `%{}` |
  | `[:kathikon, :job, :coalesced]` | A unique `Kathikon.insert/3` matched an existing job and wrote nothing. | `%{count: 1}` | Job metadata of the existing job, plus `:submitted_queue`, the queue of the rejected insert. |
  | `[:kathikon, :job, :claimed]` | A job was claimed, by a dispatcher or `Kathikon.claim/2`. | `%{}` | Job metadata. `:state` is `:running`. |
  | `[:kathikon, :job, :started]` | The claimed job moved to `:running`. Emitted right after `:claimed`. | `%{}` | Same as `:claimed`. |
  | `[:kathikon, :job, :completed]` | `perform/1` returned `:ok` or `{:ok, value}` and the job completed. | `%{duration: d}` | Job metadata and `:duration`. `:state` is `:completed`. |
  | `[:kathikon, :job, :stop]` | Right after `:completed`. | `%{duration: d}` | Job metadata, `:duration` and `result: :ok`. `:state` is `:running`. |
  | `[:kathikon, :job, :sleep]` | `perform/1` returned `{:sleep, seconds}` and the job was deferred. | `%{duration: d}` | Job metadata and `:duration`. |
  | `[:kathikon, :job, :retry]` | An attempt failed and the job became `:retryable`. | `%{duration: d}` | Job metadata and `:duration`. |
  | `[:kathikon, :job, :retried]` | Same moment as `:retry`. Also emitted by `Kathikon.retry/2`. | `%{duration: d}` from the dispatcher, `%{}` from `Kathikon.retry/2`. | Job metadata, and `:duration` from the dispatcher. From `Kathikon.retry/2` `:state` is `:available` or `:scheduled`. |
  | `[:kathikon, :job, :failed]` | An attempt failed and the job did not become `:retryable`: it is `:dead`. | `%{duration: d}` | Job metadata and `:duration`. |
  | `[:kathikon, :job, :dead]` | An attempt failed and the job became `:dead`. Emitted right before `:failed`. | `%{duration: d}` | Job metadata and `:duration`. |
  | `[:kathikon, :job, :discard]` | `perform/1` returned `{:discard, reason}`. | `%{duration: d}` | Job metadata and `:duration`. |
  | `[:kathikon, :job, :cancel]` | `Kathikon.cancel/2` cancelled a job. | `%{}` | Job metadata. `:state` is `:cancelled`. |
  | `[:kathikon, :job, :prune]` | The pruner deleted a terminal job. | `%{}` | `:queue`, `:job_id`, `:state`. |
  | `[:kathikon, :job, :undecodable]` | A claim on `Kathikon.Storage.Ecto` found a job whose payload this node cannot decode, for example because its worker module exists only in another release. Emitted once per job per node. | `%{count: 1}` | `:job_id`, `:queue`, `:worker` (the module name, a string), `:state`, `:node`, and `:action`: `:skipped` (left for another node) or `:cancelled` (with `undecodable: :cancel`). |

  Events that a dispatcher emits describe the job as it was claimed: `:state` is
  `:running` (except for `:completed`) and `:attempt` is the number of the attempt
  that ran, starting at 1. Events that `Kathikon.insert/3`, `Kathikon.claim/2`,
  `Kathikon.claim_available/2`, `Kathikon.retry/2` and `Kathikon.cancel/2` emit
  set `:attempt` to the job's `attempts` at that moment, which is `0` for a job
  that has not ended an attempt. `:node` is the node that claimed the job, or the
  local node when the job is not claimed.

  ## Batch events

  | Event | Emitted when | Measurements | Metadata |
  |-------|--------------|--------------|----------|
  | `[:kathikon, :batch, :started]` | A batch was started. | `%{children: n}` | `:batch_id`, `:parent_job_id` |
  | `[:kathikon, :batch, :completed]` | A batch finished with all children successful. | `%{success_count: n}` | `:batch_id`, `:parent_job_id` |

  ## Runtime events

  | Event | Emitted when | Measurements | Metadata |
  |-------|--------------|--------------|----------|
  | `[:kathikon, :scheduler, :tick]` | The promoter moved due `:scheduled` jobs to `:available`. Not emitted when none were due. | `%{promoted: n}` | `%{}` |
  | `[:kathikon, :scheduler, :cron_tick]` | The cron tick fired at least one schedule. | `%{fired: n}` | `%{}` |
  | `[:kathikon, :scheduler, :fired]` | `Kathikon.schedule/3` inserted a one-time job. | `%{count: 1}` | `:worker`, `:job_id`, `:queue` |
  | `[:kathikon, :scheduler, :fired]` | A cron schedule inserted its job. | `%{count: 1}` | `:worker`, `:schedule_id`, `:job_id` |
  | `[:kathikon, :pruner, :tick]` | The pruner deleted at least one job. | `%{pruned: n}` | `%{}` |
  | `[:kathikon, :dispatcher, :poll]` | A dispatcher claimed a job on a poll. | `%{count: 1}` | `:queue`, `:job_id` |
  | `[:kathikon, :storage, :error]` | A dispatcher, the promoter, the pruner or the cron tick could not reach storage: the connection failed, the database driver returned an error, or the pool did not answer. The process waits longer before its next attempt (see "Ride out database outages" in `docs/guides/deploying.md`). | `%{count: 1}` | `:operation` (`:claim`, `:job_result`, `:batch_child_finished`, `:promote`, `:prune` or `:cron_tick`), `:error` (the exception, or `{:exit, reason}`), `:node` |

  ## Attaching a handler

  A handler module, with a function that is called for every attached event:

      defmodule MyApp.TelemetryForwarder do
        def handle_event(event, measurements, metadata, pid) do
          send(pid, {:telemetry, event, measurements, metadata})
          :ok
        end
      end

  Attach it with an external function capture (a local function or an anonymous
  function works but is slower) and a config value, here the current process:

      :ok =
        :telemetry.attach_many(
          "my-app-kathikon",
          [[:kathikon, :job, :completed], [:kathikon, :job, :dead]],
          &MyApp.TelemetryForwarder.handle_event/4,
          self()
        )

  Detach with `:telemetry.detach("my-app-kathikon")`. `:telemetry` detaches a
  handler that raises.

  The handler runs in the process that emitted the event. For job events from a
  queue that is the dispatcher, so keep handlers fast. This session attaches the
  handler, runs a job and receives the `:completed` event:

      iex> :ok =
      ...>   :telemetry.attach(
      ...>     "doc-completed",
      ...>     [:kathikon, :job, :completed],
      ...>     &MyApp.TelemetryForwarder.handle_event/4,
      ...>     self()
      ...>   )
      iex> {:ok, job} = Kathikon.insert(MyApp.ReportExportWorker, %{"report_id" => 7})
      iex> :ok = MyApp.QueueRunner.drain(:default)
      iex> receive do
      ...>   {:telemetry, [:kathikon, :job, :completed], %{duration: duration}, metadata} ->
      ...>     {is_integer(duration), metadata.job_id == job.id, metadata.state, metadata.attempt}
      ...> after
      ...>   1_000 -> :timeout
      ...> end
      {true, true, :completed, 1}
      iex> :telemetry.detach("doc-completed")
      :ok

  ## The default logger

  `attach_default_logger/0` logs every event in `events/0` at the `:info` level, for
  development and debugging.
  """

  require Logger

  @prefix [:kathikon]

  # Every event Kathikon emits, without the prefix. The default logger attaches
  # to all of them; docs/guides/telemetry-and-observability.md lists the same set.
  @events [
    [:job, :inserted],
    [:job, :inserted_many],
    [:job, :coalesced],
    [:job, :claimed],
    [:job, :started],
    [:job, :completed],
    [:job, :failed],
    [:job, :retried],
    [:job, :dead],
    [:job, :stop],
    [:job, :sleep],
    [:job, :retry],
    [:job, :discard],
    [:job, :cancel],
    [:job, :prune],
    [:job, :undecodable],
    [:batch, :started],
    [:batch, :completed],
    [:scheduler, :tick],
    [:scheduler, :cron_tick],
    [:scheduler, :fired],
    [:pruner, :tick],
    [:dispatcher, :poll],
    [:storage, :error]
  ]

  @doc """
  Returns every event name Kathikon emits, each with the `[:kathikon]` prefix.

  Takes no arguments and does not fail. Use it to attach one handler to every event.

  ## Examples

      iex> [:kathikon, :job, :inserted] in Kathikon.Telemetry.events()
      true

      iex> Enum.all?(Kathikon.Telemetry.events(), &match?([:kathikon | _], &1))
      true

  Attach a handler to all events:

      iex> handler = &MyApp.TelemetryForwarder.handle_event/4
      iex> :ok = :telemetry.attach_many("doc-events", Kathikon.Telemetry.events(), handler, self())
      iex> :telemetry.detach("doc-events")
      :ok
  """
  @spec events() :: [[atom()]]
  def events, do: Enum.map(@events, &(@prefix ++ &1))

  @doc false
  def event(suffix, measurements \\ %{}, metadata \\ %{}) do
    :telemetry.execute(@prefix ++ suffix, measurements, metadata)
  end

  @doc """
  Attaches a handler that logs Kathikon events with `Logger` at the `:info` level.

  The handler id is `"kathikon-default-logger"`. It logs every event that `events/0`
  returns, which is every event in the tables above.

  A log line has the form
  `[kathikon] kathikon.job.completed queue=default job=<id> <measurements> <metadata>`.

  ## Returns

    * `:ok` - the handler is attached.
    * `{:error, :already_exists}` - the handler is already attached.

  Remove it with `:telemetry.detach("kathikon-default-logger")`.

  ## Examples

      iex> Kathikon.Telemetry.attach_default_logger()
      :ok
      iex> Kathikon.Telemetry.attach_default_logger()
      {:error, :already_exists}
      iex> :telemetry.detach("kathikon-default-logger")
      :ok
  """
  @spec attach_default_logger() :: :ok | {:error, :already_exists}
  def attach_default_logger do
    :telemetry.attach_many("kathikon-default-logger", events(), &__MODULE__.log_event/4, nil)
  end

  @doc false
  def log_event(event, measurements, metadata, _config) do
    event_name = Enum.join(event, ".")
    queue = Map.get(metadata, :queue, "-")
    job_id = Map.get(metadata, :job_id, "-")

    Logger.info(
      "[kathikon] #{event_name} queue=#{queue} job=#{job_id} #{inspect(measurements)} #{inspect(Map.drop(metadata, [:job]))}"
    )
  end
end
