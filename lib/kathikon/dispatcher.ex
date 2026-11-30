defmodule Kathikon.Dispatcher do
  @moduledoc ~S"""
  Process that claims and runs the jobs of one queue on this node.

  `Kathikon.Queue` starts one dispatcher per queue, registered in
  `Kathikon.Registry` under `{:dispatcher, queue}`. A dispatcher loops: it
  polls storage for jobs that are ready, starts a task for each one, and writes
  the outcome back to storage when the task returns.

  ## Configuration

    * `queues: [name: [concurrency: n]]` - the most jobs this dispatcher runs
      at once. Default `10`, also for a queue that is not listed.
    * `poll_interval` - milliseconds between polls. Default `200`. The next poll
      is scheduled after the current one finishes.

  Both are read when the dispatcher starts, so changing them needs a restart
  of the dispatcher. Pausing is checked on every poll, see
  `Kathikon.QueueControl`.

  ## How a poll works

    1. If the queue is paused, the poll ends.
    2. The free slots are `concurrency` minus the jobs running now. With no free
       slot, the poll ends.
    3. The dispatcher asks the storage backend to claim and start up to that
       many jobs in one atomic step. A job is claimable when its state is
       `:available` or `:retryable` and its `available_at` is not in the future.
       Jobs come highest `priority` first, then by oldest `available_at`. Each
       claimed job goes from `:claimed` to `:running`, so no job stays
       `:claimed`, and two dispatchers never get the same job. If storage
       returns an error, the poll ends and the next poll tries again. If
       storage cannot be reached (see "Storage outages" below), the next poll
       waits longer.
    4. For every job started, the dispatcher emits `[:kathikon, :dispatcher, :poll]`
       (measurement `%{count: 1}`), `[:kathikon, :job, :claimed]` and
       `[:kathikon, :job, :started]`, then starts a linked task that runs
       `worker.perform(job)`.

  ## How a job finishes

  The task times the call and sends the result to the dispatcher, which writes
  it to storage. The attempt number is the job's `attempts` plus one. The worker
  result decides the new state:

  | `perform/1` result                     | Storage call and new state                                              |
  | -------------------------------------- | ----------------------------------------------------------------------- |
  | `:ok`                                  | Completed. The stored result is `:ok` (`nil` with `result: :discard`).  |
  | `{:ok, value}`                         | Completed with `value` as the result (`nil` with `result: :discard`).   |
  | `{:sleep, seconds}`, integer `> 0`     | Deferred: back to `:scheduled` at now plus `seconds`. Not an attempt.   |
  | `{:sleep, other}`                      | Failed as `{:invalid_sleep, other}`, counted as an attempt.             |
  | `{:discard, reason}`                   | Discarded. No retry.                                                    |
  | `{:retry, reason}`                     | Failed with `reason`, the same as `{:error, reason}`.                   |
  | `{:error, reason}`                     | Failed with `reason`.                                                   |
  | exception raised                       | Failed with `{:exception, exception, stacktrace}`.                      |
  | `throw`, `exit` or other error raised  | Failed with `{kind, reason}`, where kind is `:throw`, `:exit` or `:error`. |

  A failed attempt takes one of two paths:

    * When the attempt number is below the job's `max_attempts`, the job becomes
      `:retryable` and its `available_at` moves forward by a backoff of
      `min(attempt * attempt * 5, 86_400)` seconds. The error is appended to the
      job's `errors`.
    * Otherwise the job goes through `:failed` to `:dead`.

  Any other return value is not handled: the dispatcher process fails with a
  `CaseClauseError` and `Kathikon.Queue` restarts it, and the job stays
  `:running`. Return one of the shapes above.

  If storage rejects the write (for example because the job was changed
  meanwhile), the dispatcher drops the outcome without events and the job keeps
  the state storage has. After a completed, failed or discarded job is written,
  the dispatcher tells `Kathikon.Batch` so the parent batch can advance.

  ## Storage outages

  When a claim or a result write fails because the database cannot be reached
  (a lost connection, a database driver error, or a pool or repo process that is
  gone or does not answer), the dispatcher logs a warning, emits
  `[:kathikon, :storage, :error]` and carries on:

    * After a failed claim, the next poll waits twice as long as the last one, up
      to 30 seconds. The first successful claim restores `poll_interval`.
    * A result that could not be written is kept in the dispatcher and written
      again with the same backoff, so a short outage does not leave a finished
      job `:running`. Its events fire once the write succeeds. The same applies
      to telling `Kathikon.Batch` about the finished job.

  Any other exception from storage still crashes the dispatcher.

  ## Telemetry

  Besides the claim events above, the finish emits (measurement `%{duration: d}`
  in native time units, metadata with `queue`, `job_id`, `worker`, `state`,
  `attempt`, `duration` and `node`):

    * Completed: `[:kathikon, :job, :completed]`, then `[:kathikon, :job, :stop]`
      with `result: :ok` in the metadata.
    * Deferred: `[:kathikon, :job, :sleep]`.
    * Discarded: `[:kathikon, :job, :discard]`.
    * Failed and scheduled for retry: `[:kathikon, :job, :retried]` and
      `[:kathikon, :job, :retry]`.
    * Failed and out of attempts: `[:kathikon, :job, :dead]` and
      `[:kathikon, :job, :failed]`.

  ## Example

  A worker that returns each kind of result, selected by its args:

      defmodule MyApp.OutcomeWorker do
        use Kathikon.Worker

        @impl true
        def perform(%Kathikon.Job{args: %{"outcome" => outcome}}) do
          case outcome do
            "ok" -> :ok
            "value" -> {:ok, %{rows: 3}}
            "sleep" -> {:sleep, 60}
            "bad_sleep" -> {:sleep, 0}
            "discard" -> {:discard, :not_needed}
            "retry" -> {:retry, :busy}
            "error" -> {:error, :boom}
            "raise" -> raise "boom"
            "throw" -> throw(:ball)
            "exit" -> exit(:shutdown)
          end
        end
      end

  With the default `max_attempts` of 20, a job with `"outcome" => "error"`
  fails on the first attempt, becomes `:retryable` and runs again after 5
  seconds. A job with `"outcome" => "discard"` becomes `:discarded` at once.

  See `docs/job_lifecycle.md` and `docs/guides/retries-and-errors.md`.
  """

  use GenServer

  alias Kathikon.{Batch, Job, QueueControl, Storage, StorageGuard, Telemetry}

  @poll_message :poll

  @doc false
  def start_link(opts) do
    queue = Keyword.fetch!(opts, :queue)
    GenServer.start_link(__MODULE__, opts, name: via(queue))
  end

  @doc false
  def via(queue), do: {:via, Registry, {Kathikon.Registry, {:dispatcher, queue}}}

  @impl true
  def init(opts) do
    queue = Keyword.fetch!(opts, :queue)
    config = Keyword.fetch!(opts, :config)
    poll_interval = Keyword.get(opts, :poll_interval, Kathikon.Config.poll_interval())
    storage = Keyword.get(opts, :storage, Storage)

    state = %{
      queue: queue,
      config: config,
      concurrency: Keyword.get(config, :concurrency, 10),
      poll_interval: poll_interval,
      storage: storage,
      running: %{},
      dispatcher_id: self(),
      # Polls in a row that could not reach storage; it sets the backoff.
      failures: 0,
      # Results that could not be written yet, by job id.
      pending: %{}
    }

    schedule_poll(poll_interval)
    {:ok, state}
  end

  @impl true
  def handle_info(@poll_message, state) do
    state =
      if QueueControl.paused?(state.queue) do
        state
      else
        maybe_claim_jobs(state)
      end

    schedule_poll(StorageGuard.next_interval(state.poll_interval, state.failures))
    {:noreply, state}
  end

  def handle_info({:retry_result, job_id}, state) do
    case Map.pop(state.pending, job_id) do
      {nil, _pending} -> {:noreply, state}
      {entry, pending} -> {:noreply, finish(%{state | pending: pending}, entry)}
    end
  end

  @impl true
  def handle_info({ref, _result}, state) when is_reference(ref) do
    {:noreply, %{state | running: Map.delete(state.running, ref)}}
  end

  @impl true
  def handle_info({:DOWN, ref, :process, _pid, _reason}, state) do
    {:noreply, %{state | running: Map.delete(state.running, ref)}}
  end

  defp maybe_claim_jobs(state) do
    slots = state.concurrency - map_size(state.running)

    if slots > 0 do
      claim_and_run(state, slots)
    else
      state
    end
  end

  defp claim_and_run(state, slots) do
    claimant = build_claimant(state)

    claim = fn -> state.storage.claim_and_start_available_jobs(state.queue, slots, claimant) end

    case StorageGuard.run(:claim, claim) do
      {:ok, jobs} ->
        state = %{state | failures: 0}

        Enum.reduce(jobs, state, fn running, acc ->
          emit_claim_telemetry(state.queue, running)
          run_job(acc, running)
        end)

      {:error, {:storage_unavailable, _}} ->
        %{state | failures: state.failures + 1}

      {:error, _} ->
        %{state | failures: 0}
    end
  end

  defp emit_claim_telemetry(queue, running) do
    Telemetry.event([:dispatcher, :poll], %{count: 1}, %{queue: queue, job_id: running.id})
    Telemetry.event([:job, :claimed], %{}, job_metadata(running))
    Telemetry.event([:job, :started], %{}, job_metadata(running))
  end

  defp build_claimant(state) do
    %{
      node: node(),
      pid: inspect(self()),
      claimed_at: DateTime.utc_now(),
      dispatcher_id: state.dispatcher_id
    }
  end

  defp run_job(state, job) do
    parent = self()

    task =
      Task.async(fn ->
        execute_job(job, parent, state.storage)
      end)

    %{state | running: Map.put(state.running, task.ref, task.pid)}
  end

  defp execute_job(job, dispatcher, storage) do
    start_time = System.monotonic_time()
    attempt = job.attempts + 1

    result =
      try do
        job.worker.perform(job)
      rescue
        exception ->
          {:error, {:exception, exception, __STACKTRACE__}}
      catch
        kind, reason ->
          {:error, {kind, reason}}
      end

    duration = System.monotonic_time() - start_time
    GenServer.cast(dispatcher, {:job_finished, job, result, duration, attempt, storage})
  end

  @impl true
  def handle_cast({:job_finished, job, result, duration, attempt, storage}, state) do
    metadata = Map.merge(job_metadata(job), %{attempt: attempt, duration: duration})

    entry = %{
      step: :persist,
      job: job,
      result: result,
      duration: duration,
      metadata: metadata,
      storage: storage,
      failures: 0
    }

    {:noreply, finish(state, entry)}
  end

  # Writes a finished job's result, then tells its batch. When storage cannot
  # be reached, the entry is kept and the step is tried again after a backoff,
  # so a short outage does not lose the result. Events fire once the write
  # succeeds.
  defp finish(state, %{step: :persist} = entry) do
    persist = fn ->
      persist_job_result(entry.storage, entry.job, entry.result, entry.metadata, entry.duration)
    end

    case StorageGuard.run(:job_result, persist) do
      {:error, {:storage_unavailable, _}} ->
        keep_pending(state, entry)

      {:ok, finished} ->
        finish(state, %{entry | step: {:batch, finished}, failures: 0})

      _ ->
        state
    end
  end

  defp finish(state, %{step: {:batch, finished}} = entry) do
    case StorageGuard.run(:batch_child_finished, fn -> Batch.handle_child_finished(finished) end) do
      {:error, {:storage_unavailable, _}} -> keep_pending(state, entry)
      _ -> state
    end
  end

  defp keep_pending(state, entry) do
    entry = %{entry | failures: entry.failures + 1}
    delay = StorageGuard.next_interval(state.poll_interval, entry.failures)
    Process.send_after(self(), {:retry_result, entry.job.id}, delay)
    %{state | pending: Map.put(state.pending, entry.job.id, entry)}
  end

  defp persist_job_result(storage, job, result, metadata, duration) do
    case result do
      :ok ->
        storage.complete_job(job.id, :ok, metadata)
        |> emit_stop(metadata, duration)

      {:ok, value} ->
        storage.complete_job(job.id, value, metadata)
        |> emit_stop(metadata, duration)

      {:sleep, seconds} when is_integer(seconds) and seconds > 0 ->
        defer_job(storage, job, seconds, metadata, duration)

      {:discard, reason} ->
        storage.discard_job(job.id, reason, metadata)
        |> emit_discard(metadata, duration)

      failure ->
        persist_failure(storage, job, failure, metadata, duration)
    end
  end

  defp persist_failure(storage, job, {:retry, reason}, metadata, duration) do
    storage.fail_job(job.id, reason, Map.put(metadata, :force_retry, true))
    |> emit_retry(metadata, duration)
  end

  defp persist_failure(storage, job, failure, metadata, duration) do
    storage.fail_job(job.id, failure_reason(failure), metadata)
    |> emit_failure(metadata, duration)
  end

  defp failure_reason({:error, reason}), do: reason
  defp failure_reason({:sleep, invalid}), do: {:invalid_sleep, invalid}
  # Any return outside the documented set fails the job instead of crashing
  # the dispatcher.
  defp failure_reason(other), do: {:invalid_return, other}

  defp defer_job(storage, job, seconds, metadata, duration) do
    at = DateTime.add(DateTime.utc_now(), seconds, :second)

    case storage.defer_job(job.id, at, Map.put(metadata, :seconds, seconds)) do
      {:ok, _} ->
        Telemetry.event([:job, :sleep], %{duration: duration}, metadata)
        nil

      {:error, reason} ->
        storage.fail_job(job.id, {:defer_failed, reason}, metadata)
        |> emit_failure(metadata, duration)
    end
  end

  defp emit_stop({:ok, job}, metadata, duration) do
    Telemetry.event(
      [:job, :completed],
      %{duration: duration},
      Map.put(metadata, :state, job.state)
    )

    Telemetry.event([:job, :stop], %{duration: duration}, Map.put(metadata, :result, :ok))
    {:ok, job}
  end

  defp emit_stop({:error, _reason}, _metadata, _duration), do: nil

  defp emit_failure({:ok, job}, metadata, duration) do
    if job.state == :dead do
      Telemetry.event([:job, :dead], %{duration: duration}, metadata)
    end

    if job.state == :retryable do
      Telemetry.event([:job, :retried], %{duration: duration}, metadata)
      Telemetry.event([:job, :retry], %{duration: duration}, metadata)
    else
      Telemetry.event([:job, :failed], %{duration: duration}, metadata)
    end

    {:ok, job}
  end

  defp emit_failure({:error, _reason}, _metadata, _duration), do: nil

  defp emit_retry(result, metadata, duration), do: emit_failure(result, metadata, duration)

  defp emit_discard({:ok, job}, metadata, duration) do
    Telemetry.event([:job, :discard], %{duration: duration}, metadata)
    {:ok, job}
  end

  defp emit_discard({:error, _reason}, _metadata, _duration), do: nil

  defp job_metadata(%Job{} = job) do
    %{
      queue: job.queue,
      job_id: job.id,
      worker: job.worker,
      state: job.state,
      attempt: job.attempts + 1,
      node: node()
    }
  end

  defp schedule_poll(interval) do
    Process.send_after(self(), @poll_message, interval)
  end
end
