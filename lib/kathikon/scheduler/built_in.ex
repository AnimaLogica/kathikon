defmodule Kathikon.Scheduler.BuiltIn do
  @moduledoc """
  Default scheduler adapter. It stores recurring schedules in the storage
  backend and fires them from a tick process.

  It implements `Kathikon.Scheduler.Behaviour`. Use it through
  `Kathikon.Scheduler`, `Kathikon.schedule/3` or `Kathikon.Cron`.

  ## One-time jobs

  `schedule_once/3` inserts a normal Kathikon job. With `:at` or `:in` the job
  starts in the `:scheduled` state and `Kathikon.Scheduler.Promoter` makes it
  `:available` when its time arrives. With neither option the job is available
  at once. Each call emits `[:kathikon, :scheduler, :fired]` with the metadata
  `worker`, `job_id` and `queue`.

  ## Recurring schedules

  `schedule_recurring/3` writes a schedule map (`t:schedule/0`) to storage.
  `Kathikon.Scheduler.BuiltIn.Tick` loads all schedules on each tick. For each
  schedule whose cron expression matches the current minute and that has not
  fired in that minute, it calls `Kathikon.insert/3` with the schedule's
  worker, args and options, and stores the time as `last_fired_at`. If the
  insert returns an error, the schedule is not marked as fired and the next
  tick in the same minute tries again.

  Every node runs the tick. With a storage backend that implements
  `c:Kathikon.Storage.lock_schedule/2` (Mnesia and `Kathikon.Storage.Ecto` do),
  a run fires once even when several nodes tick at the same moment: the insert
  and the new `last_fired_at` are written in one transaction while the
  schedule is locked, and a node that waited for the lock finds the run already
  fired. `update_schedule/2` takes the same lock, so an update never undoes a
  run that fired meanwhile.

  Matching is per minute and uses the configured timezone, see
  `Kathikon.Cron.Expression` and `Kathikon.Timezone`. The tick does not catch
  up: a minute that no tick lands in is skipped. Cron syntax is limited to `*`
  and single numbers, so use `Kathikon.Scheduler.Quantum` or your own adapter
  when you need ranges, steps or lists.

  The tick process does not start when `config :kathikon, cron_tick: false`.

  ## Examples

      iex> {:ok, id} =
      ...>   Kathikon.Scheduler.BuiltIn.schedule_recurring(MyApp.DigestWorker, %{},
      ...>     cron: "@hourly",
      ...>     queue: :priority
      ...>   )
      iex> {:ok, schedule} = Kathikon.Scheduler.BuiltIn.fetch_schedule(id)
      iex> {schedule.cron, schedule.queue, schedule.last_fired_at}
      {"@hourly", :priority, nil}

      iex> {:ok, job_id} = Kathikon.Scheduler.BuiltIn.schedule_once(MyApp.ReportWorker, %{}, in: 90)
      iex> {:ok, job} = Kathikon.fetch(job_id)
      iex> job.state
      :scheduled
  """

  @behaviour Kathikon.Scheduler.Behaviour

  alias Kathikon.Cron.Expression
  alias Kathikon.{Storage, Telemetry}

  @typedoc """
  A recurring schedule as stored and returned by this adapter.

    * `:id` - schedule id. A 16 character lowercase hex string unless set with
      the `:id` option.
    * `:worker` - the worker module of the jobs to create.
    * `:args` - the job arguments.
    * `:cron` - the cron expression as given, for example `"0 9 * * *"` or
      `"@daily"`. Presets are not expanded in storage.
    * `:queue` - the target queue. Default `:default`.
    * `:opts` - the remaining `Kathikon.insert/3` options, for example
      `[priority: 5]`. Default `[]`.
    * `:inserted_at` - when the schedule was registered, in UTC.
    * `:last_fired_at` - when the schedule last created a job, in UTC, or `nil`
      if it has not fired since it was registered or its `:cron` was changed.

  Example:

      %{
        id: "3f9a1c0d5b7e2a64",
        worker: MyApp.DigestWorker,
        args: %{"list" => "all"},
        cron: "0 9 * * *",
        queue: :default,
        opts: [priority: 5],
        inserted_at: ~U[2026-01-05 08:00:00.000000Z],
        last_fired_at: nil
      }
  """
  @type schedule :: %{
          id: Kathikon.Scheduler.Behaviour.schedule_id(),
          worker: module(),
          args: map(),
          cron: String.t(),
          queue: atom(),
          opts: keyword(),
          inserted_at: DateTime.t(),
          last_fired_at: DateTime.t() | nil
        }

  @doc """
  Inserts a job that runs at a time, after a delay, or immediately.

  ## Arguments

    * `worker` - a module that implements `Kathikon.Worker`.
    * `args` - the job arguments.
    * `opts` - keyword list, see below.

  ## Options

    * `:at` - `DateTime` or `NaiveDateTime`. A naive value is wall clock time in
      the configured timezone. Takes precedence over `:in`.
    * `:in` - seconds from now.
    * Every other key, including `:schedule_at` and `:schedule_in`, is passed to
      `Kathikon.insert/3`: `:queue`, `:priority`, `:max_attempts`, `:unique`
      and so on.

  An `:at` time in the past inserts the job as `:available`. An `:in` value
  always inserts it as `:scheduled`, even `in: 0`, and the promoter makes it
  available at its next tick.

  ## Returns

    * `{:ok, job_id}` with the job id as a string.
    * `{:error, {:invalid_schedule_at, reason}}` when `:at` cannot be converted
      to UTC. `reason` is `:ambiguous_local_time` for a naive time inside a
      daylight saving gap.
    * `{:error, reason}` for a uniqueness or storage error, for example
      `{:error, {:unique_key_failed, reason}}`.

  ## Examples

      iex> {:ok, job_id} = Kathikon.Scheduler.BuiltIn.schedule_once(MyApp.EmailWorker, %{}, in: 60)
      iex> {:ok, job} = Kathikon.fetch(job_id)
      iex> {job.state, job.queue}
      {:scheduled, :default}

      iex> {:ok, job_id} =
      ...>   Kathikon.Scheduler.BuiltIn.schedule_once(MyApp.EmailWorker, %{}, at: ~U[2020-01-01 00:00:00Z])
      iex> {:ok, job} = Kathikon.fetch(job_id)
      iex> job.state
      :available
  """
  @impl true
  @spec schedule_once(module(), map(), keyword()) :: {:ok, String.t()} | {:error, term()}
  def schedule_once(worker, args, opts) when is_atom(worker) do
    schedule_opts =
      cond do
        at = Keyword.get(opts, :at) ->
          [schedule_at: at] ++ Keyword.delete(opts, :at)

        in_seconds = Keyword.get(opts, :in) ->
          [schedule_in: in_seconds] ++ Keyword.delete(opts, :in)

        true ->
          opts
      end

    # `insert_with_status/3` emits `[:job, :inserted]` or `[:job, :coalesced]`.
    # `[:scheduler, :fired]` means a new job was written, so a coalesce skips it.
    with {:ok, job, status} <- Kathikon.insert_with_status(worker, args, schedule_opts) do
      if status == :inserted do
        Telemetry.event([:scheduler, :fired], %{count: 1}, %{
          worker: worker,
          job_id: job.id,
          queue: job.queue
        })
      end

      {:ok, job.id}
    end
  end

  @doc """
  Registers a recurring schedule in storage.

  Registering an existing `:id` again replaces that schedule and resets
  `:last_fired_at`.

  ## Arguments

    * `worker` - a module that implements `Kathikon.Worker`.
    * `args` - the job arguments for every job the schedule creates.
    * `opts` - keyword list, see below.

  ## Options

    * `:cron` - required cron expression string, see `Kathikon.Cron.Expression`.
    * `:queue` - target queue. Default `:default`.
    * `:id` - schedule id. Default is a generated 16 character hex string.
    * Every other key is stored in the schedule's `:opts` and passed to
      `Kathikon.insert/3` each time the schedule fires.

  ## Returns

    * `{:ok, schedule_id}` with the schedule id as a string.
    * `{:error, :invalid_cron}` when `:cron` does not parse.
    * `{:error, reason}` when storage fails.

  ## Raises

    * `KeyError` when `opts` has no `:cron`.
    * `FunctionClauseError` when `:cron` is not a string.

  ## Examples

      iex> {:ok, id} =
      ...>   Kathikon.Scheduler.BuiltIn.schedule_recurring(MyApp.DigestWorker, %{"list" => "all"},
      ...>     cron: "0 9 * * *",
      ...>     id: "daily-digest",
      ...>     priority: 5
      ...>   )
      iex> id
      "daily-digest"
      iex> {:ok, schedule} = Kathikon.Scheduler.BuiltIn.fetch_schedule(id)
      iex> {schedule.cron, schedule.queue, schedule.opts}
      {"0 9 * * *", :default, [priority: 5]}

      iex> Kathikon.Scheduler.BuiltIn.schedule_recurring(MyApp.DigestWorker, %{}, cron: "61 * * * *")
      {:error, :invalid_cron}
  """
  @impl true
  @spec schedule_recurring(module(), map(), keyword()) :: {:ok, String.t()} | {:error, term()}
  def schedule_recurring(worker, args, opts) when is_atom(worker) do
    cron = Keyword.fetch!(opts, :cron)

    with {:ok, _} <- Expression.parse(cron) do
      queue = Keyword.get(opts, :queue, :default)
      id = Keyword.get(opts, :id, generate_id())

      schedule = %{
        id: id,
        worker: worker,
        args: args,
        cron: cron,
        queue: queue,
        opts: Keyword.drop(opts, [:cron, :queue, :id]),
        inserted_at: DateTime.utc_now(),
        last_fired_at: nil
      }

      with {:ok, _} <- Storage.write_schedule(schedule) do
        {:ok, schedule.id}
      end
    end
  end

  @doc """
  Changes a stored recurring schedule.

  ## Arguments

    * `schedule_id` - the id of the schedule, a string.
    * `opts` - the changes, a keyword list.

  ## Options

    * `:cron` - new cron expression. Also resets `:last_fired_at` to `nil`.
    * `:worker` - new worker module.
    * `:args` - new job arguments.
    * `:queue` - new target queue.
    * Every other key except `:id` is merged into the stored `:opts`, replacing
      existing keys of the same name.

  A key whose value is `nil` leaves the stored value unchanged, except that
  `cron: nil` still resets `:last_fired_at`. The `:id` cannot be changed.

  ## Returns

    * `{:ok, schedule}` with the updated `t:schedule/0`.
    * `{:error, :not_found}` when no schedule has that id.
    * `{:error, :invalid_cron}` when the new `:cron` does not parse.
    * `{:error, reason}` when storage fails.

  ## Examples

      iex> {:ok, id} = Kathikon.Scheduler.BuiltIn.schedule_recurring(MyApp.DigestWorker, %{}, cron: "0 9 * * *")
      iex> {:ok, schedule} = Kathikon.Scheduler.BuiltIn.update_schedule(id, cron: "30 9 * * *", queue: :priority)
      iex> {schedule.cron, schedule.queue}
      {"30 9 * * *", :priority}

      iex> {:ok, id} = Kathikon.Scheduler.BuiltIn.schedule_recurring(MyApp.DigestWorker, %{}, cron: "0 9 * * *")
      iex> Kathikon.Scheduler.BuiltIn.update_schedule(id, cron: "nope")
      {:error, :invalid_cron}
      iex> Kathikon.Scheduler.BuiltIn.update_schedule("missing", queue: :priority)
      {:error, :not_found}
  """
  @impl true
  @spec update_schedule(String.t(), keyword()) :: {:ok, schedule()} | {:error, term()}
  def update_schedule(schedule_id, opts) do
    # The update runs under the schedule's lock on the stored schedule, so it
    # cannot write back a `last_fired_at` that a cron run changed meanwhile.
    with :ok <- validate_cron_change(opts) do
      Storage.lock_schedule(schedule_id, fn schedule ->
        updated = build_updated_schedule(schedule, opts)
        {:write, updated, updated}
      end)
    end
  end

  defp build_updated_schedule(schedule, opts) do
    cron_changed = Keyword.has_key?(opts, :cron)

    schedule
    |> apply_schedule_updates(opts)
    |> maybe_reset_last_fired(cron_changed)
  end

  @doc """
  Fetches a stored recurring schedule.

  ## Arguments

    * `schedule_id` - the id of the schedule, a string.

  ## Returns

    * `{:ok, schedule}` with the `t:schedule/0`.
    * `{:error, :not_found}` when no schedule has that id.

  ## Examples

      iex> {:ok, id} = Kathikon.Scheduler.BuiltIn.schedule_recurring(MyApp.DigestWorker, %{}, cron: "@daily")
      iex> {:ok, schedule} = Kathikon.Scheduler.BuiltIn.fetch_schedule(id)
      iex> schedule.worker
      MyApp.DigestWorker

      iex> Kathikon.Scheduler.BuiltIn.fetch_schedule("missing")
      {:error, :not_found}
  """
  @impl true
  @spec fetch_schedule(String.t()) :: {:ok, schedule()} | {:error, term()}
  def fetch_schedule(schedule_id) do
    Storage.fetch_schedule(schedule_id)
  end

  @doc """
  Deletes a stored recurring schedule.

  Returns `:ok` whether or not the schedule existed. Jobs the schedule already
  created are not affected.

  ## Examples

      iex> {:ok, id} = Kathikon.Scheduler.BuiltIn.schedule_recurring(MyApp.DigestWorker, %{}, cron: "@daily")
      iex> Kathikon.Scheduler.BuiltIn.cancel_schedule(id)
      :ok
      iex> Kathikon.Scheduler.BuiltIn.fetch_schedule(id)
      {:error, :not_found}
  """
  @impl true
  @spec cancel_schedule(String.t()) :: :ok
  def cancel_schedule(schedule_id) do
    Storage.delete_schedule(schedule_id)
    :ok
  end

  @doc """
  Lists all stored recurring schedules.

  ## Arguments

    * `opts` - ignored. Default `[]`.

  ## Returns

  `{:ok, schedules}`, a list of `t:schedule/0` in no particular order. The list
  is empty when nothing is registered.

  ## Examples

      iex> Kathikon.Scheduler.BuiltIn.list_schedules()
      {:ok, []}
      iex> {:ok, id} = Kathikon.Scheduler.BuiltIn.schedule_recurring(MyApp.DigestWorker, %{}, cron: "@daily")
      iex> {:ok, [schedule]} = Kathikon.Scheduler.BuiltIn.list_schedules()
      iex> schedule.id == id
      true
  """
  @impl true
  @spec list_schedules(keyword()) :: {:ok, [schedule()]}
  def list_schedules(_opts \\ []) do
    {:ok, Storage.list_schedules()}
  end

  @doc false
  def fire_due_schedules(now \\ DateTime.utc_now()) do
    Storage.list_schedules()
    |> Enum.reduce(0, &fire_schedule_if_due(&1, &2, now))
  end

  # The check on the listed schedule skips the ones that are plainly not due
  # without taking a lock. A due one is fired under its lock, which checks again.
  defp fire_schedule_if_due(schedule, count, now) do
    if due?(schedule, now),
      do: count + fire_schedule(schedule.id, now),
      else: count
  end

  # Every node ticks, so two nodes can find the same run due at once. The
  # insert and the new `last_fired_at` are written in one transaction under the
  # schedule's lock: the second node waits, then reads the `last_fired_at` the
  # first one wrote and finds the run no longer due. An insert error rolls the
  # whole run back, so the next tick tries again. Returns 1 when this call
  # inserted the run's job, else 0.
  defp fire_schedule(id, now) do
    case Storage.lock_schedule(id, &insert_run(&1, now)) do
      {:ok, {:inserted, schedule, job}} ->
        Telemetry.event([:scheduler, :fired], %{count: 1}, %{
          worker: schedule.worker,
          schedule_id: schedule.id,
          job_id: job.id,
          queue: job.queue
        })

        1

      # A unique duplicate of this run already exists, and the failed insert
      # rolled the transaction back. The run is done, so mark it fired in a new
      # one; otherwise every tick in the minute would retry the same insert.
      {:error, :unique} ->
        _ = mark_fired(id, now)
        0

      _other ->
        0
    end
  end

  defp insert_run(schedule, now) do
    if due?(schedule, now) do
      opts = Keyword.merge(schedule.opts, queue: schedule.queue)

      case Kathikon.insert_with_status(schedule.worker, schedule.args, opts) do
        {:ok, job, :inserted} -> {:write, fired(schedule, now), {:inserted, schedule, job}}
        # A unique duplicate already exists: the run is done.
        {:ok, _job, :coalesced} -> {:write, fired(schedule, now), :coalesced}
        {:error, reason} -> {:error, reason}
      end
    else
      {:ok, :not_due}
    end
  end

  defp mark_fired(id, now) do
    Storage.lock_schedule(id, fn schedule ->
      if due?(schedule, now),
        do: {:write, fired(schedule, now), :marked},
        else: {:ok, :not_due}
    end)
  end

  defp due?(schedule, now), do: Expression.due?(schedule.cron, schedule.last_fired_at, now)

  defp fired(schedule, now), do: %{schedule | last_fired_at: now}

  defp validate_cron_change(opts) do
    case Keyword.get(opts, :cron) do
      nil -> :ok
      cron -> if match?({:ok, _}, Expression.parse(cron)), do: :ok, else: {:error, :invalid_cron}
    end
  end

  defp apply_schedule_updates(schedule, opts) do
    schedule
    |> put_if_present(:cron, opts)
    |> put_if_present(:worker, opts)
    |> put_if_present(:args, opts)
    |> put_if_present(:queue, opts)
    |> merge_schedule_opts(opts)
  end

  defp put_if_present(map, key, opts) do
    case Keyword.get(opts, key) do
      nil -> map
      value -> Map.put(map, key, value)
    end
  end

  defp merge_schedule_opts(schedule, opts) do
    extra_opts = Keyword.drop(opts, [:cron, :worker, :args, :queue, :id])
    %{schedule | opts: Keyword.merge(schedule.opts, extra_opts)}
  end

  defp maybe_reset_last_fired(schedule, true), do: %{schedule | last_fired_at: nil}
  defp maybe_reset_last_fired(schedule, false), do: schedule

  defp generate_id do
    Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
  end
end
