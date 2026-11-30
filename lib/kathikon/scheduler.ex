defmodule Kathikon.Scheduler do
  @moduledoc """
  Scheduling facade that delegates to the configured scheduler adapter.

  The adapter is a module that implements `Kathikon.Scheduler.Behaviour`. It
  defaults to `Kathikon.Scheduler.BuiltIn` and is read from the application
  environment on every call:

      config :kathikon, scheduler: Kathikon.Scheduler.BuiltIn

  Two kinds of work are scheduled:

    * One-time jobs (`:at` or `:in`). The adapter creates one job that runs
      later. The call returns the job id.
    * Recurring schedules (`:cron`). The adapter registers a schedule that
      creates a job each time its cron expression matches. The call returns
      the schedule id.

  `Kathikon.schedule/3` and the functions in `Kathikon.Cron` call into this
  module. Use this module directly when you want the adapter contract without
  the extra argument checks of those functions.

  ## Examples

      iex> {:ok, job_id} = Kathikon.Scheduler.schedule(MyApp.DigestWorker, %{}, in: 300)
      iex> {:ok, job} = Kathikon.fetch(job_id)
      iex> job.state
      :scheduled

      iex> {:ok, id} =
      ...>   Kathikon.Scheduler.schedule(MyApp.DigestWorker, %{}, cron: "0 9 * * *")
      iex> {:ok, schedule} = Kathikon.Scheduler.fetch_schedule(id)
      iex> schedule.cron
      "0 9 * * *"

  See `docs/scheduling.md` and `Kathikon.Scheduler.Behaviour`.
  """

  alias Kathikon.Scheduler.Behaviour

  @doc """
  Schedules a one-time job or registers a recurring schedule.

  The call goes to the adapter's `schedule_recurring/3` when `opts` contains
  `:cron`, and to `schedule_once/3` otherwise.

  ## Arguments

    * `worker` - a module that implements `Kathikon.Worker`.
    * `args` - the job arguments, a map.
    * `opts` - a keyword list, see below.

  ## Options

    * `:at` - `DateTime` or `NaiveDateTime` for a one-time run. A naive value
      is read as wall clock time in the configured timezone, see
      `Kathikon.Timezone`. A time in the past makes the job available at once.
      Takes precedence over `:in`.
    * `:in` - seconds from now for a one-time run.
    * `:cron` - a cron expression for a recurring schedule, see
      `Kathikon.Cron.Expression`.
    * `:queue` - target queue. Default `:default`.
    * `:id` - schedule id for a recurring schedule, built-in adapter only.
      Default is a generated id.
    * Any other option accepted by `Kathikon.insert/3` (`:priority`,
      `:max_attempts`, `:unique`, and so on) is passed to the job insert. A
      recurring schedule stores them and applies them to every job it creates.

  With neither `:at`, `:in` nor `:cron`, the built-in adapter inserts a job
  that is available immediately.

  ## Returns

    * `{:ok, job_id}` for a one-time job. The id is a string.
    * `{:ok, schedule_id}` for a recurring schedule.
    * `{:error, :invalid_cron}` when `:cron` does not parse.
    * `{:error, {:invalid_schedule_at, reason}}` when `:at` cannot be converted
      to UTC. `reason` is `:ambiguous_local_time` for a naive time that does
      not exist in the configured timezone (a daylight saving gap).
    * `{:error, reason}` for any other adapter or storage failure, for example
      `{:error, {:unique_key_failed, reason}}`.

  ## Raises

  `FunctionClauseError` when `worker` is not an atom or `args` is not a map,
  or when `:cron` is not a string (built-in adapter).

  ## Examples

      iex> {:ok, job_id} = Kathikon.Scheduler.schedule(MyApp.EmailWorker, %{}, in: 60)
      iex> {:ok, job} = Kathikon.fetch(job_id)
      iex> {job.state, job.queue}
      {:scheduled, :default}

      iex> {:ok, _job_id} =
      ...>   Kathikon.Scheduler.schedule(MyApp.EmailWorker, %{}, at: ~N[2020-01-01 09:00:00])
      iex> {:ok, id} =
      ...>   Kathikon.Scheduler.schedule(MyApp.DigestWorker, %{"digest" => true},
      ...>     cron: "@daily",
      ...>     queue: :priority
      ...>   )
      iex> {:ok, schedule} = Kathikon.Scheduler.fetch_schedule(id)
      iex> {schedule.cron, schedule.queue}
      {"@daily", :priority}

      iex> Kathikon.Scheduler.schedule(MyApp.DigestWorker, %{}, cron: "every day")
      {:error, :invalid_cron}
  """
  @spec schedule(module(), map(), keyword()) :: {:ok, term()} | {:error, term()}
  def schedule(worker, args, opts \\ []) when is_atom(worker) and is_map(args) do
    if Keyword.has_key?(opts, :cron) do
      adapter().schedule_recurring(worker, args, opts)
    else
      adapter().schedule_once(worker, args, opts)
    end
  end

  @doc """
  Updates a recurring schedule in place.

  Changing `:cron` resets the last-fired timestamp so the new expression can
  match on the next tick.

  ## Arguments

    * `schedule_id` - the id returned when the schedule was registered.
    * `opts` - the changes, a keyword list.

  ## Options

  With the built-in adapter:

    * `:cron` - new cron expression.
    * `:worker` - new worker module.
    * `:args` - new job arguments.
    * `:queue` - new target queue.
    * Any other key except `:id` is merged into the stored job options.

  The Quantum adapter accepts only `:cron`.

  ## Returns

    * `{:ok, schedule}` with the updated schedule.
    * `{:error, :not_found}` when no schedule has that id.
    * `{:error, :invalid_cron}` when the new `:cron` does not parse.
    * `{:error, reason}` for other adapter failures. Adapter specific errors
      are listed in `Kathikon.Scheduler.Quantum`.

  ## Examples

      iex> {:ok, id} = Kathikon.Scheduler.schedule(MyApp.DigestWorker, %{}, cron: "0 9 * * *")
      iex> {:ok, schedule} = Kathikon.Scheduler.update_schedule(id, cron: "0 10 * * *")
      iex> schedule.cron
      "0 10 * * *"

      iex> Kathikon.Scheduler.update_schedule("missing", cron: "0 10 * * *")
      {:error, :not_found}
  """
  @spec update_schedule(Behaviour.schedule_id(), keyword()) ::
          {:ok, Behaviour.schedule()} | {:error, term()}
  def update_schedule(schedule_id, opts), do: adapter().update_schedule(schedule_id, opts)

  @doc """
  Fetches a registered recurring schedule by id.

  ## Returns

    * `{:ok, schedule}` where `schedule` is a map. The built-in adapter
      returns the keys described in `t:Kathikon.Scheduler.BuiltIn.schedule/0`.
    * `{:error, :not_found}` when no schedule has that id.

  ## Examples

      iex> {:ok, id} = Kathikon.Scheduler.schedule(MyApp.DigestWorker, %{}, cron: "0 9 * * *")
      iex> {:ok, schedule} = Kathikon.Scheduler.fetch_schedule(id)
      iex> schedule.cron
      "0 9 * * *"

      iex> Kathikon.Scheduler.fetch_schedule("missing")
      {:error, :not_found}
  """
  @spec fetch_schedule(Behaviour.schedule_id()) ::
          {:ok, Behaviour.schedule()} | {:error, term()}
  def fetch_schedule(schedule_id), do: adapter().fetch_schedule(schedule_id)

  @doc """
  Cancels a registered recurring schedule.

  The built-in adapter returns `:ok` whether or not the id exists. Jobs that
  the schedule already created are not affected.

  ## Returns

    * `:ok` when the schedule is gone.
    * `{:error, reason}` when the adapter fails.

  ## Examples

      iex> {:ok, id} = Kathikon.Scheduler.schedule(MyApp.DigestWorker, %{}, cron: "0 9 * * *")
      iex> Kathikon.Scheduler.cancel_schedule(id)
      :ok
      iex> Kathikon.Scheduler.fetch_schedule(id)
      {:error, :not_found}
  """
  @spec cancel_schedule(Behaviour.schedule_id()) :: :ok | {:error, term()}
  def cancel_schedule(schedule_id), do: adapter().cancel_schedule(schedule_id)

  @doc """
  Lists the registered recurring schedules.

  `opts` is passed to the adapter. Neither shipped adapter reads any option.

  ## Returns

    * `{:ok, schedules}` where `schedules` is a list of schedule maps in no
      particular order.
    * `{:error, reason}` when the adapter fails.

  ## Examples

      iex> {:ok, []} = Kathikon.Scheduler.list_schedules()
      iex> {:ok, id} = Kathikon.Scheduler.schedule(MyApp.DigestWorker, %{}, cron: "0 9 * * *")
      iex> {:ok, [schedule]} = Kathikon.Scheduler.list_schedules()
      iex> schedule.id == id
      true
  """
  @spec list_schedules(keyword()) :: {:ok, [Behaviour.schedule()]} | {:error, term()}
  def list_schedules(opts \\ []), do: adapter().list_schedules(opts)

  @doc false
  @spec adapter() :: module()
  def adapter do
    Application.get_env(:kathikon, :scheduler, Kathikon.Scheduler.BuiltIn)
  end
end
