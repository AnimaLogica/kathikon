defmodule Kathikon.Cron do
  @moduledoc """
  Recurring jobs on a cron schedule.

  `insert/3` registers a schedule. Each time the schedule's cron expression
  matches the clock, the scheduler inserts a normal Kathikon job for the
  schedule's worker and args. With the built-in adapter, schedules are stored
  in the configured storage backend (Mnesia or Ecto), next to the jobs.

  The functions here are a thin layer over `Kathikon.Scheduler`, and they
  work with the configured scheduler adapter, `Kathikon.Scheduler.BuiltIn` by
  default. The built-in adapter fires schedules from
  `Kathikon.Scheduler.BuiltIn.Tick`. With `Kathikon.Scheduler.Quantum`, Quantum
  fires them.

  ## Cron expressions

  An expression has five fields (`minute hour day-of-month month day-of-week`),
  each `*` or one integer, or it is a preset such as `@daily`. Ranges, steps,
  lists and names are not supported. See `Kathikon.Cron.Expression` for the
  full syntax and for what is accepted and rejected.

  Fields and presets are matched in the zone set with
  `config :kathikon, timezone: ...` (default `"Etc/UTC"`), so `@daily` is local
  midnight. See `Kathikon.Timezone`.

  ## Examples

      iex> {:ok, id} =
      ...>   Kathikon.Cron.insert(MyApp.DigestWorker, %{"list" => "all"},
      ...>     cron: "0 9 * * *",
      ...>     queue: :default
      ...>   )
      iex> {:ok, schedule} = Kathikon.Cron.update(id, cron: "0 10 * * *")
      iex> schedule.cron
      "0 10 * * *"
      iex> Kathikon.Cron.cancel(id)
      :ok

  See `docs/scheduling.md`.
  """

  alias Kathikon.Cron.Expression

  @doc """
  Registers a recurring schedule.

  The schedule creates a job for `worker` with `args` each time `:cron`
  matches. Options other than `:cron`, `:queue` and `:id` are stored and passed
  to `Kathikon.insert/3` for every created job.

  ## Arguments

    * `worker` - a module that implements `Kathikon.Worker`.
    * `args` - the job arguments, a map.
    * `opts` - a keyword list, see below.

  ## Options

    * `:cron` - required cron expression string, see `Kathikon.Cron.Expression`.
    * `:queue` - queue for the created jobs. Default `:default`.
    * `:id` - schedule id. Registering an id that exists replaces that schedule.
      Use it to register the same schedule on every boot without duplicates.
      Built-in adapter only. Default is a generated id.
    * Other options, such as `:priority` or `:max_attempts`, are passed to
      `Kathikon.insert/3` for each created job.

  ## Returns

    * `{:ok, schedule_id}`. The id is a string with the built-in adapter. With
      the Quantum adapter it is the Quantum job name, which is an atom if you
      passed one as `:name`.
    * `{:error, :missing_cron}` when `opts` has no `:cron`.
    * `{:error, :invalid_cron}` when `:cron` does not parse.
    * `{:error, reason}` for other adapter or storage failures.

  ## Raises

  `FunctionClauseError` when `worker` is not an atom, `args` is not a map, or
  `:cron` is not a string.

  ## Examples

      iex> {:ok, id} =
      ...>   Kathikon.Cron.insert(MyApp.DigestWorker, %{"list" => "all"},
      ...>     cron: "0 9 * * *",
      ...>     queue: :priority,
      ...>     priority: 5
      ...>   )
      iex> {:ok, schedule} = Kathikon.Cron.fetch(id)
      iex> {schedule.cron, schedule.queue, schedule.opts}
      {"0 9 * * *", :priority, [priority: 5]}

      iex> {:ok, "digest"} = Kathikon.Cron.insert(MyApp.DigestWorker, %{}, cron: "@daily", id: "digest")
      iex> {:ok, "digest"} = Kathikon.Cron.insert(MyApp.DigestWorker, %{}, cron: "@hourly", id: "digest")
      iex> {:ok, [schedule]} = Kathikon.Cron.list()
      iex> schedule.cron
      "@hourly"

      iex> Kathikon.Cron.insert(MyApp.DigestWorker, %{})
      {:error, :missing_cron}
      iex> Kathikon.Cron.insert(MyApp.DigestWorker, %{}, cron: "* * * * 9")
      {:error, :invalid_cron}
  """
  @spec insert(module(), map(), keyword()) :: {:ok, term()} | {:error, term()}
  def insert(worker, args, opts \\ []) when is_atom(worker) and is_map(args) do
    case Keyword.fetch(opts, :cron) do
      :error -> {:error, :missing_cron}
      {:ok, cron} -> Kathikon.Scheduler.schedule(worker, args, Keyword.put(opts, :cron, cron))
    end
  end

  @doc """
  Changes a registered schedule.

  Changing `:cron` also resets the last-fired time of the schedule, so the new
  expression can match in the minute of the update.

  ## Arguments

    * `schedule_id` - the id that `insert/3` returned, a string.
    * `opts` - the changes, a keyword list.

  ## Options

  With the built-in adapter:

    * `:cron` - new cron expression.
    * `:worker` - new worker module.
    * `:args` - new job arguments.
    * `:queue` - new queue.
    * Other keys except `:id` are merged into the stored job options and replace
      keys of the same name. A key set to `nil` is ignored.

  The Quantum adapter accepts only `:cron`.

  ## Returns

    * `{:ok, schedule}` with the updated schedule map.
    * `{:error, :not_found}` when no schedule has that id.
    * `{:error, :invalid_cron}` when the new `:cron` does not parse.
    * `{:error, reason}` for other failures. The Quantum adapter also returns
      `{:error, :missing_cron}` and `{:error, :not_supported}`.

  ## Raises

  `FunctionClauseError` when `schedule_id` is not a string.

  ## Examples

      iex> {:ok, id} = Kathikon.Cron.insert(MyApp.DigestWorker, %{}, cron: "0 9 * * *")
      iex> {:ok, schedule} = Kathikon.Cron.update(id, cron: "0 10 * * *", queue: :priority)
      iex> {schedule.cron, schedule.queue}
      {"0 10 * * *", :priority}

      iex> Kathikon.Cron.update("missing", cron: "0 10 * * *")
      {:error, :not_found}
  """
  @spec update(String.t(), keyword()) :: {:ok, map()} | {:error, term()}
  def update(schedule_id, opts) when is_binary(schedule_id) do
    Kathikon.Scheduler.update_schedule(schedule_id, opts)
  end

  @doc """
  Fetches a registered schedule by id.

  ## Arguments

    * `schedule_id` - the id that `insert/3` returned, a string.

  ## Returns

    * `{:ok, schedule}`. With the built-in adapter, a map with the keys
      described in `t:Kathikon.Scheduler.BuiltIn.schedule/0`.
    * `{:error, :not_found}` when no schedule has that id.

  ## Raises

  `FunctionClauseError` when `schedule_id` is not a string.

  ## Examples

      iex> {:ok, id} = Kathikon.Cron.insert(MyApp.DigestWorker, %{"list" => "all"}, cron: "@daily")
      iex> {:ok, schedule} = Kathikon.Cron.fetch(id)
      iex> {schedule.worker, schedule.args, schedule.cron}
      {MyApp.DigestWorker, %{"list" => "all"}, "@daily"}

      iex> Kathikon.Cron.fetch("missing")
      {:error, :not_found}
  """
  @spec fetch(String.t()) :: {:ok, map()} | {:error, term()}
  def fetch(schedule_id) when is_binary(schedule_id) do
    Kathikon.Scheduler.fetch_schedule(schedule_id)
  end

  @doc """
  Cancels a registered schedule.

  The schedule stops creating jobs. Jobs it already created are not affected.
  The built-in adapter returns `:ok` for an unknown id as well.

  ## Arguments

    * `schedule_id` - the id that `insert/3` returned, a string.

  ## Returns

    * `:ok`.
    * `{:error, reason}` when the adapter fails.

  ## Raises

  `FunctionClauseError` when `schedule_id` is not a string.

  ## Examples

      iex> {:ok, id} = Kathikon.Cron.insert(MyApp.DigestWorker, %{}, cron: "@daily")
      iex> Kathikon.Cron.cancel(id)
      :ok
      iex> Kathikon.Cron.fetch(id)
      {:error, :not_found}
  """
  @spec cancel(String.t()) :: :ok | {:error, term()}
  def cancel(schedule_id) when is_binary(schedule_id) do
    Kathikon.Scheduler.cancel_schedule(schedule_id)
  end

  @doc """
  Lists all registered schedules.

  ## Arguments

    * `opts` - passed to the adapter, which ignores it. Default `[]`.

  ## Returns

    * `{:ok, schedules}` with a list of schedule maps in no particular order.
    * `{:error, reason}` when the adapter fails.

  ## Examples

      iex> Kathikon.Cron.list()
      {:ok, []}
      iex> {:ok, id} = Kathikon.Cron.insert(MyApp.DigestWorker, %{}, cron: "@daily")
      iex> {:ok, [schedule]} = Kathikon.Cron.list()
      iex> schedule.id == id
      true
  """
  @spec list(keyword()) :: {:ok, [map()]} | {:error, term()}
  def list(opts \\ []), do: Kathikon.Scheduler.list_schedules(opts)

  @doc """
  Returns whether a cron expression is valid.

  Equivalent to `Kathikon.Cron.Expression.valid?/1`.

  ## Arguments

    * `expression` - a string, a five-field expression or a preset.

  ## Raises

  `FunctionClauseError` when `expression` is not a string.

  ## Examples

      iex> Kathikon.Cron.valid?("0 9 * * *")
      true

      iex> Kathikon.Cron.valid?("@daily")
      true

      iex> Kathikon.Cron.valid?("not a cron")
      false

      iex> Kathikon.Cron.valid?("*/5 * * * *")
      false
  """
  @spec valid?(String.t()) :: boolean()
  def valid?(expression), do: Expression.valid?(expression)

  @doc """
  Expands a preset (`@hourly`, `@daily`, and so on) to a five-field expression.

  A string that is not a preset is returned unchanged. Equivalent to
  `Kathikon.Cron.Expression.expand/1`.

  ## Arguments

    * `expression` - a string.

  ## Raises

  `FunctionClauseError` when `expression` is not a string.

  ## Examples

      iex> Kathikon.Cron.expand("@daily")
      "0 0 * * *"

      iex> Kathikon.Cron.expand("30 2 * * 1")
      "30 2 * * 1"
  """
  @spec expand(String.t()) :: String.t()
  def expand(expression), do: Expression.expand(expression)
end
