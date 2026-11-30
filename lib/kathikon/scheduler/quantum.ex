defmodule Kathikon.Scheduler.Quantum do
  @moduledoc """
  Optional scheduler adapter that lets Quantum decide when recurring schedules
  fire.

  Quantum owns the clock. Kathikon owns the durable work: when Quantum fires a
  schedule, the task it runs inserts a normal Kathikon job with
  `Kathikon.insert/3`, so execution, retries, history, dead-lettering, batches
  and reporting work as for any other job. One-time jobs (`:at`, `:in`) do not
  involve Quantum: `schedule_once/3` hands them to `Kathikon.Scheduler.BuiltIn`.

  The adapter implements `Kathikon.Scheduler.Behaviour`. It needs the optional
  `:quantum` dependency and a module that implements
  `Kathikon.Scheduler.Quantum.Scheduler`, which wraps your Quantum scheduler.

  ## Configuration

      config :kathikon,
        scheduler: Kathikon.Scheduler.Quantum,
        quantum_scheduler: MyApp.KathikonScheduler

  `quantum_scheduler` has no default. See `Kathikon.Scheduler.Quantum.Scheduler`
  for a complete `MyApp.KathikonScheduler`. Add the Quantum scheduler it wraps
  to your supervision tree.

  Cron expressions are validated with `Kathikon.Cron.Expression` before they
  reach Quantum, so only the subset described there is accepted.

  ## What a recurring schedule does

  `schedule_recurring/3` calls `add_job/2` on the configured module with the
  cron string, a task and a run strategy. The task is a tuple that calls
  `Kathikon.insert/3` with the worker, args and the remaining options of the
  registration. Quantum runs it with `Quantum.RunStrategy.Local`, on one node.

  ## Differences from the built-in adapter

    * `Kathikon.Scheduler.BuiltIn.Tick` is not involved. The `:cron_tick`
      setting has no effect on Quantum schedules.
    * Schedule ids are Quantum job names. A name you pass as `:name` can be an
      atom, but `Kathikon.Cron` functions only accept strings, so use
      `Kathikon.Scheduler` functions with atom names.
    * `update_schedule/2` changes only the cron expression.
    * The schedule maps from `fetch_schedule/1` have the keys `:id`, `:cron`
      and `:state`. Those from `list_schedules/1` have `:id`, `:schedule` and
      `:state`. Neither has the worker or args.
    * Jobs that fire are not recorded as `[:kathikon, :scheduler, :fired]`
      events. Only the insert events of the created jobs are emitted.

  ## Errors common to all functions

    * `{:error, :quantum_not_available}` when the `:quantum` dependency is not
      loaded.
    * `{:error, :quantum_scheduler_not_configured}` when `quantum_scheduler` is
      not set.
    * `{:error, :quantum_scheduler_not_loaded}` when the configured module
      cannot be loaded.

  ## Examples

  The examples run against an in-memory stand-in for `MyApp.KathikonScheduler`.

      iex> {:ok, name} =
      ...>   Kathikon.Scheduler.Quantum.schedule_recurring(MyApp.DigestWorker, %{},
      ...>     cron: "0 9 * * *",
      ...>     name: :digest
      ...>   )
      iex> name
      :digest
      iex> Kathikon.Scheduler.Quantum.fetch_schedule(:digest)
      {:ok, %{id: :digest, cron: "0 9 * * *", state: :active}}

  See `docs/quantum_adapter.md`.
  """

  @compile {:no_warn_undefined, [Quantum]}

  @behaviour Kathikon.Scheduler.Behaviour

  alias Kathikon.Cron.Expression
  alias Kathikon.Scheduler.BuiltIn

  @doc false
  def available? do
    case Application.get_env(:kathikon, :quantum_available) do
      nil -> Code.ensure_loaded?(Quantum)
      fun when is_function(fun, 1) -> fun.(Quantum)
      bool when is_boolean(bool) -> bool
    end
  end

  @doc """
  Inserts a one-time job through the built-in scheduler.

  Quantum is not used for the schedule. The function checks that the adapter is
  usable, then calls `Kathikon.Scheduler.BuiltIn.schedule_once/3`.

  ## Arguments and options

  The same as `Kathikon.Scheduler.BuiltIn.schedule_once/3`.

  ## Returns

    * `{:ok, job_id}` with the job id as a string.
    * `{:error, :quantum_not_available}`, `{:error, :quantum_scheduler_not_configured}`
      or `{:error, :quantum_scheduler_not_loaded}`, see the moduledoc.
    * The errors of `Kathikon.Scheduler.BuiltIn.schedule_once/3`.

  ## Examples

      iex> {:ok, job_id} =
      ...>   Kathikon.Scheduler.Quantum.schedule_once(MyApp.EmailWorker, %{}, in: 30)
      iex> {:ok, job} = Kathikon.fetch(job_id)
      iex> job.state
      :scheduled

      iex> Application.delete_env(:kathikon, :quantum_scheduler)
      iex> Kathikon.Scheduler.Quantum.schedule_once(MyApp.EmailWorker, %{}, in: 30)
      {:error, :quantum_scheduler_not_configured}
  """
  @impl true
  @spec schedule_once(module(), map(), keyword()) :: {:ok, String.t()} | {:error, term()}
  def schedule_once(worker, args, opts) do
    with :ok <- ensure_quantum!(),
         :ok <- ensure_scheduler_module!() do
      BuiltIn.schedule_once(worker, args, opts)
    end
  end

  @doc """
  Registers a recurring schedule with the configured Quantum scheduler.

  ## Arguments

    * `worker` - a module that implements `Kathikon.Worker`.
    * `args` - the job arguments for every job the schedule creates.
    * `opts` - keyword list, see below.

  ## Options

    * `:cron` - required cron expression, see `Kathikon.Cron.Expression`. The
      string is handed to Quantum as it is, so a preset such as `"@daily"` is
      passed on unexpanded.
    * `:name` - the Quantum job name, which becomes the schedule id. Default is
      the string `"kathikon_<worker>_<n>"`, for example
      `"kathikon_MyApp.DigestWorker_12"`.
    * Every other key is passed to `Kathikon.insert/3` each time the schedule
      fires: `:queue`, `:priority`, `:max_attempts` and so on. Do not pass
      `:id`, which would become the job id of every created job.

  ## Returns

    * `{:ok, name}` with the job name when the scheduler returns `{:ok, _}`.
    * `{:ok, value}` when the scheduler returns something other than an
      `:ok` or `:error` tuple, for example the bare `:ok`.
    * `{:error, :invalid_cron}` when `:cron` does not parse. This is checked
      first.
    * `{:error, reason}` when the scheduler returns it, or one of the common
      errors in the moduledoc.

  ## Raises

    * `KeyError` when `opts` has no `:cron`.
    * `FunctionClauseError` when `:cron` is not a string.

  ## Examples

      iex> Kathikon.Scheduler.Quantum.schedule_recurring(MyApp.DigestWorker, %{},
      ...>   cron: "0 9 * * *",
      ...>   name: :digest,
      ...>   queue: :priority
      ...> )
      {:ok, :digest}

      iex> {:ok, name} =
      ...>   Kathikon.Scheduler.Quantum.schedule_recurring(MyApp.DigestWorker, %{}, cron: "@hourly")
      iex> String.starts_with?(name, "kathikon_MyApp.DigestWorker_")
      true

      iex> Kathikon.Scheduler.Quantum.schedule_recurring(MyApp.DigestWorker, %{}, cron: "every day")
      {:error, :invalid_cron}
  """
  @impl true
  @spec schedule_recurring(module(), map(), keyword()) :: {:ok, term()} | {:error, term()}
  def schedule_recurring(worker, args, opts) do
    cron = Keyword.fetch!(opts, :cron)

    with {:ok, _} <- Expression.parse(cron),
         :ok <- ensure_quantum!(),
         :ok <- ensure_scheduler_module!(),
         scheduler <- quantum_scheduler_module() do
      job_name = Keyword.get(opts, :name, generate_name(worker))

      schedule_opts = [
        schedule: cron,
        task: {__MODULE__, :enqueue, [worker, args, Keyword.drop(opts, [:cron, :name])]},
        run_strategy: Quantum.RunStrategy.Local
      ]

      case scheduler.add_job(job_name, schedule_opts) do
        {:ok, _} -> {:ok, job_name}
        {:error, reason} -> {:error, reason}
        other -> {:ok, other}
      end
    end
  end

  @doc """
  Changes the cron expression of a Quantum recurring schedule.

  Only `:cron` is read from `opts`. Other keys are ignored. The call needs the
  configured module to export `update_job/2`.

  ## Arguments

    * `schedule_id` - the Quantum job name that `schedule_recurring/3` returned.
    * `opts` - keyword list with the required `:cron`, the new expression.

  ## Returns

    * `{:ok, %{id: name, cron: schedule, state: state}}` with the updated job.
    * `{:error, :missing_cron}` when `opts` has no `:cron`, or it is `nil`.
    * `{:error, :invalid_cron}` when `:cron` does not parse.
    * `{:error, :not_supported}` when the module does not export `update_job/2`.
    * `{:error, reason}` when `update_job/2` returns it, for example
      `{:error, :not_found}`, or one of the common errors in the moduledoc.

  ## Examples

      iex> {:ok, _} =
      ...>   Kathikon.Scheduler.Quantum.schedule_recurring(MyApp.DigestWorker, %{},
      ...>     cron: "0 9 * * *",
      ...>     name: :digest
      ...>   )
      iex> Kathikon.Scheduler.Quantum.update_schedule(:digest, cron: "0 10 * * *")
      {:ok, %{id: :digest, cron: "0 10 * * *", state: :active}}

      iex> Kathikon.Scheduler.Quantum.update_schedule(:digest, [])
      {:error, :missing_cron}
      iex> Kathikon.Scheduler.Quantum.update_schedule(:digest, cron: "nope")
      {:error, :invalid_cron}
      iex> Kathikon.Scheduler.Quantum.update_schedule(:unknown, cron: "0 10 * * *")
      {:error, :not_found}
  """
  @impl true
  @spec update_schedule(term(), keyword()) :: {:ok, map()} | {:error, term()}
  def update_schedule(schedule_id, opts) do
    cron = Keyword.get(opts, :cron)

    with :ok <- validate_cron_change(cron),
         :ok <- ensure_quantum!(),
         :ok <- ensure_scheduler_module!(),
         scheduler <- quantum_scheduler_module(),
         true <- function_exported?(scheduler, :update_job, 2),
         {:ok, job} <- scheduler.update_job(schedule_id, schedule: cron) do
      {:ok, quantum_schedule_map(job)}
    else
      false -> {:error, :not_supported}
      other -> other
    end
  end

  @doc """
  Fetches a recurring schedule from the configured Quantum scheduler.

  Uses `fetch_job/1` when the module exports it, and searches `jobs/0` by name
  otherwise.

  ## Arguments

    * `schedule_id` - the Quantum job name.

  ## Returns

    * `{:ok, %{id: name, cron: schedule, state: state}}`. `cron` is whatever the
      scheduler stores in the job's `:schedule` field.
    * `{:error, :not_found}` when the job does not exist.
    * `{:error, reason}` when `fetch_job/1` returns another error, or one of
      the common errors in the moduledoc.

  ## Examples

      iex> {:ok, _} =
      ...>   Kathikon.Scheduler.Quantum.schedule_recurring(MyApp.DigestWorker, %{},
      ...>     cron: "0 9 * * *",
      ...>     name: :digest
      ...>   )
      iex> Kathikon.Scheduler.Quantum.fetch_schedule(:digest)
      {:ok, %{id: :digest, cron: "0 9 * * *", state: :active}}
      iex> Kathikon.Scheduler.Quantum.fetch_schedule(:unknown)
      {:error, :not_found}
  """
  @impl true
  @spec fetch_schedule(term()) :: {:ok, map()} | {:error, term()}
  def fetch_schedule(schedule_id) do
    with :ok <- ensure_quantum!(),
         :ok <- ensure_scheduler_module!(),
         scheduler <- quantum_scheduler_module() do
      if function_exported?(scheduler, :fetch_job, 1) do
        fetch_quantum_schedule(scheduler, schedule_id)
      else
        find_quantum_schedule(scheduler, schedule_id)
      end
    end
  end

  defp fetch_quantum_schedule(scheduler, schedule_id) do
    case scheduler.fetch_job(schedule_id) do
      {:ok, job} -> {:ok, quantum_schedule_map(job)}
      other -> other
    end
  end

  defp find_quantum_schedule(scheduler, schedule_id) do
    case Enum.find(scheduler.jobs(), &(&1.name == schedule_id)) do
      nil -> {:error, :not_found}
      job -> {:ok, quantum_schedule_map(job)}
    end
  end

  defp quantum_schedule_map(job) do
    %{id: job.name, cron: job.schedule, state: job.state}
  end

  @doc """
  Removes a recurring schedule from the configured Quantum scheduler.

  The result of `delete_job/1` is ignored, so an unknown name returns `:ok`.
  Jobs the schedule already created are not affected.

  ## Arguments

    * `schedule_id` - the Quantum job name.

  ## Returns

    * `:ok` after `delete_job/1` was called.
    * `{:error, reason}` for one of the common errors in the moduledoc.

  ## Examples

      iex> {:ok, _} =
      ...>   Kathikon.Scheduler.Quantum.schedule_recurring(MyApp.DigestWorker, %{},
      ...>     cron: "0 9 * * *",
      ...>     name: :digest
      ...>   )
      iex> Kathikon.Scheduler.Quantum.cancel_schedule(:digest)
      :ok
      iex> Kathikon.Scheduler.Quantum.fetch_schedule(:digest)
      {:error, :not_found}
  """
  @impl true
  @spec cancel_schedule(term()) ::
          :ok
          | {:error,
             :quantum_not_available
             | :quantum_scheduler_not_configured
             | :quantum_scheduler_not_loaded}
  def cancel_schedule(schedule_id) do
    with :ok <- ensure_quantum!(),
         :ok <- ensure_scheduler_module!(),
         scheduler <- quantum_scheduler_module() do
      scheduler.delete_job(schedule_id)
      :ok
    end
  end

  @doc """
  Lists the jobs of the configured Quantum scheduler.

  The list holds every job the scheduler knows, including jobs that were not
  registered through Kathikon. Note the key `:schedule`, where
  `fetch_schedule/1` uses `:cron`.

  ## Arguments

    * `opts` - ignored. Default `[]`.

  ## Returns

    * `{:ok, jobs}`, a list of `%{id: name, schedule: schedule, state: state}`.
    * `{:error, reason}` for one of the common errors in the moduledoc.

  ## Examples

      iex> {:ok, []} = Kathikon.Scheduler.Quantum.list_schedules()
      iex> {:ok, _} =
      ...>   Kathikon.Scheduler.Quantum.schedule_recurring(MyApp.DigestWorker, %{},
      ...>     cron: "0 9 * * *",
      ...>     name: :digest
      ...>   )
      iex> Kathikon.Scheduler.Quantum.list_schedules()
      {:ok, [%{id: :digest, schedule: "0 9 * * *", state: :active}]}
  """
  @impl true
  @spec list_schedules(keyword()) :: {:ok, [map()]} | {:error, term()}
  def list_schedules(_opts \\ []) do
    with :ok <- ensure_quantum!(),
         :ok <- ensure_scheduler_module!(),
         scheduler <- quantum_scheduler_module() do
      jobs =
        scheduler.jobs()
        |> Enum.map(fn job ->
          %{
            id: job.name,
            schedule: job.schedule,
            state: job.state
          }
        end)

      {:ok, jobs}
    end
  end

  @doc false
  def enqueue(worker, args, opts) when is_atom(worker) do
    Kathikon.insert(worker, args, opts)
  end

  defp ensure_quantum! do
    if available?(), do: :ok, else: {:error, :quantum_not_available}
  end

  defp ensure_scheduler_module! do
    case Application.get_env(:kathikon, :quantum_scheduler) do
      nil ->
        {:error, :quantum_scheduler_not_configured}

      mod when is_atom(mod) ->
        if Code.ensure_loaded?(mod), do: :ok, else: {:error, :quantum_scheduler_not_loaded}
    end
  end

  defp quantum_scheduler_module do
    Application.get_env(:kathikon, :quantum_scheduler)
  end

  defp generate_name(worker) do
    "kathikon_#{inspect(worker)}_#{System.unique_integer([:positive])}"
  end

  defp validate_cron_change(nil), do: {:error, :missing_cron}

  defp validate_cron_change(cron) do
    if match?({:ok, _}, Expression.parse(cron)), do: :ok, else: {:error, :invalid_cron}
  end
end
