defmodule Kathikon.Unique do
  @moduledoc """
  Uniqueness types and fingerprints.

  Application code sets uniqueness with `unique:` on `use Kathikon.Worker` or
  `Kathikon.insert/3`; see `Kathikon.insert/3` for the options. This module is
  public for two uses:

    * `default_criteria/1`, to name the default criteria explicitly in an
      insert-level `unique:` that should not inherit the worker's criteria
    * the `t:prepared/0` type and `prepare/2`, for storage backend authors.
      A backend's `insert_unique/2` receives a `t:prepared/0` map.

  ## Fingerprints

  The fingerprint is the SHA-256 of `:erlang.term_to_binary({worker, term},
  [:deterministic])`, hex encoded, where `term` is the criteria's return value.
  Deterministic encoding is stable within one OTP release and identical on
  OTP 27, 28 and 29. A future OTP release may change it; jobs inserted before
  such a change do not coalesce with jobs inserted after it.

  ## Examples

      Kathikon.insert(MyApp.MediaWorker, args,
        unique: [period: 5, criteria: &Kathikon.Unique.default_criteria/1]
      )
  """

  alias Kathikon.Job
  alias Kathikon.Job.StateMachine

  # Oban's `:successful` intent: in-flight jobs and completed jobs block a
  # duplicate. Jobs that gave up (`:failed`, `:dead`) and jobs that were
  # cancelled or discarded do not, so a retry can replace them.
  @successful_states [
    :scheduled,
    :available,
    :claimed,
    :running,
    :retryable,
    :waiting_for_children,
    :completed
  ]

  @removed_options [:keys, :by]
  @allowed_options [:period, :criteria, :timestamp, :states, :on_conflict]

  @typedoc "A function of the built job, or a `{module, function}` pair called with the job."
  @type criteria :: (Job.t() -> term()) | {module(), atom()}

  @typedoc "The job timestamp that `period` is measured from."
  @type timestamp :: :inserted_at | :scheduled_at

  @typedoc "Seconds a matching job blocks a duplicate, or `:infinity`."
  @type period :: pos_integer() | :infinity

  @typedoc "Resolved uniqueness options, before the fingerprint is computed."
  @type t :: %{
          period: period(),
          criteria: criteria(),
          timestamp: timestamp(),
          states: [atom()],
          on_conflict: :coalesce | :error
        }

  @typedoc """
  What a storage backend receives in `insert_unique/2` and in the
  `:unique_opts` of `insert_jobs/2`. No user code: the fingerprint is already
  computed.

    * `fingerprint` — hex SHA-256 of the worker and the criteria's return value
    * `period` — seconds, or `:infinity`
    * `timestamp` — the job field `period` is measured from
    * `states` — job states that count as a conflict
    * `on_conflict` — `:coalesce` returns the existing job; `:error` returns
      `{:error, :unique}`
  """
  @type prepared :: %{
          fingerprint: String.t(),
          period: period(),
          timestamp: timestamp(),
          states: [atom()],
          on_conflict: :coalesce | :error
        }

  @doc false
  @spec resolve(module(), keyword()) :: false | t()
  def resolve(worker, opts) when is_atom(worker) and is_list(opts) do
    case Keyword.fetch(opts, :unique) do
      {:ok, false} -> false
      {:ok, nil} -> from_worker(worker)
      {:ok, unique} when is_list(unique) -> merge_over_worker(worker, unique)
      {:ok, other} -> raise_not_a_list!(other)
      :error -> from_worker(worker)
    end
  end

  # Insert-level options are merged over the worker's raw options, so a
  # partial override such as `unique: [period: 5]` keeps the worker's criteria.
  defp merge_over_worker(worker, unique) do
    worker
    |> raw_worker_unique()
    |> Keyword.merge(unique)
    |> normalize!()
  end

  @doc false
  @spec from_worker(module()) :: false | t()
  def from_worker(worker) when is_atom(worker) do
    case raw_worker_unique(worker) do
      [] -> false
      unique -> normalize!(unique)
    end
  end

  # The worker's `unique_opts/0` as a list, or `[]` when it has none.
  defp raw_worker_unique(worker) do
    _ = Code.ensure_loaded(worker)

    unique = if function_exported?(worker, :unique_opts, 0), do: worker.unique_opts()

    case unique do
      unique when is_list(unique) -> unique
      unique when unique in [nil, false] -> []
      other -> raise_not_a_list!(other)
    end
  end

  @spec raise_not_a_list!(term()) :: no_return()
  defp raise_not_a_list!(other) do
    raise ArgumentError, "unique must be a keyword list or false, got: #{inspect(other)}"
  end

  @doc false
  @spec normalize!(keyword()) :: t()
  def normalize!(opts) when is_list(opts) do
    reject_removed_options!(opts)
    reject_unknown_options!(opts)

    period = fetch_period!(opts)
    timestamp = Keyword.get(opts, :timestamp, :inserted_at)
    states = normalize_states!(Keyword.get(opts, :states, :successful))
    criteria = Keyword.get(opts, :criteria, {__MODULE__, :default_criteria})
    on_conflict = Keyword.get(opts, :on_conflict, :coalesce)

    validate_period!(period)
    validate_timestamp!(timestamp)
    validate_criteria!(criteria)
    validate_on_conflict!(on_conflict)

    %{
      period: period,
      criteria: criteria,
      timestamp: timestamp,
      states: states,
      on_conflict: on_conflict
    }
  end

  @doc """
  Default criteria when `unique:` omits `:criteria`: the queue and the args.

  The worker module is always hashed on top of this.

  ## Examples

      job = Kathikon.Job.build(MyApp.Worker, %{"id" => 1}, queue: :media)
      Kathikon.Unique.default_criteria(job)
      #=> {:media, %{"id" => 1}}
  """
  @spec default_criteria(Job.t()) :: {atom(), map()}
  def default_criteria(%Job{queue: queue, args: args}), do: {queue, args}

  @doc """
  Computes the fingerprint for `job` and returns the map storage needs.

  `unique` is `false` or resolved options (`t:t/0`). Runs any user `:criteria`
  function here, in the caller, so it never executes inside a storage
  transaction.

  ## Return values

    * `{:ok, false}` — uniqueness is off
    * `{:ok, prepared}` — a `t:prepared/0` map for the backend
    * `{:error, {:unique_key_failed, reason}}` — the criteria raised (`reason`
      is the exception), threw or exited (`reason` is `{kind, value}`)

  ## Examples

      {:ok, false} = Kathikon.Unique.prepare(job, false)

      {:ok, %{fingerprint: "3373c6a7…", period: 60, on_conflict: :coalesce}} =
        Kathikon.Unique.prepare(job, resolved)
  """
  @spec prepare(Job.t(), false | t()) ::
          {:ok, false | prepared()} | {:error, {:unique_key_failed, term()}}
  def prepare(%Job{}, false), do: {:ok, false}

  def prepare(%Job{} = job, %{} = unique) do
    case term_for(job, unique) do
      {:ok, term} ->
        {:ok,
         %{
           fingerprint: hash({job.worker, term}),
           period: unique.period,
           timestamp: unique.timestamp,
           states: unique.states,
           on_conflict: unique.on_conflict
         }}

      {:error, reason} ->
        {:error, {:unique_key_failed, reason}}
    end
  end

  @doc false
  @spec conflict?(Job.t(), prepared(), DateTime.t()) :: boolean()
  def conflict?(%Job{} = job, unique, now) do
    job.state in unique.states and
      within_period?(anchor(job, unique.timestamp), unique.period, now)
  end

  defp term_for(job, %{criteria: criteria}) do
    {:ok, call_criteria(criteria, job)}
  rescue
    exception -> {:error, exception}
  catch
    kind, value -> {:error, {kind, value}}
  end

  defp call_criteria({module, function}, job), do: apply(module, function, [job])
  defp call_criteria(fun, job) when is_function(fun, 1), do: fun.(job)

  defp hash(term) do
    :crypto.hash(:sha256, :erlang.term_to_binary(term, [:deterministic]))
    |> Base.encode16(case: :lower)
  end

  defp anchor(%Job{} = job, :inserted_at), do: job.inserted_at
  defp anchor(%Job{scheduled_at: nil} = job, :scheduled_at), do: job.inserted_at
  defp anchor(%Job{scheduled_at: at}, :scheduled_at), do: at

  defp within_period?(nil, _period, _now), do: false
  defp within_period?(_at, :infinity, _now), do: true
  defp within_period?(at, period, now), do: DateTime.diff(now, at, :second) < period

  defp reject_removed_options!(opts) do
    Enum.each(@removed_options, fn key ->
      if Keyword.has_key?(opts, key) do
        raise ArgumentError, "unique :#{key} was removed; use criteria: instead"
      end
    end)
  end

  defp reject_unknown_options!(opts) do
    case Enum.reject(Keyword.keys(opts), &(&1 in @allowed_options)) do
      [] ->
        :ok

      unknown ->
        raise ArgumentError,
              "unknown unique options #{inspect(Enum.uniq(unknown))}; " <>
                "allowed: #{inspect(@allowed_options)}"
    end
  end

  defp fetch_period!(opts) do
    case Keyword.fetch(opts, :period) do
      {:ok, period} -> period
      :error -> raise ArgumentError, "unique :period is required"
    end
  end

  defp normalize_states!(:successful), do: @successful_states

  defp normalize_states!(states) when is_list(states) and states != [] do
    known = StateMachine.states()

    case Enum.reject(states, &(&1 in known)) do
      [] ->
        states

      unknown ->
        raise ArgumentError,
              "unique :states contains unknown states #{inspect(unknown)}; " <>
                "known states: #{inspect(Enum.sort(known))}"
    end
  end

  defp normalize_states!(other) do
    raise ArgumentError,
          "unique :states must be :successful or a non-empty list, got: #{inspect(other)}"
  end

  defp validate_criteria!(fun) when is_function(fun, 1), do: :ok
  defp validate_criteria!({module, function}) when is_atom(module) and is_atom(function), do: :ok

  defp validate_criteria!(other) do
    raise ArgumentError,
          "unique :criteria must be a function of arity 1 or a {module, function} pair, " <>
            "got: #{inspect(other)}"
  end

  defp validate_period!(:infinity), do: :ok
  defp validate_period!(period) when is_integer(period) and period > 0, do: :ok

  defp validate_period!(other) do
    raise ArgumentError,
          "unique :period must be a positive integer or :infinity, got: #{inspect(other)}"
  end

  defp validate_timestamp!(ts) when ts in [:inserted_at, :scheduled_at], do: :ok

  defp validate_timestamp!(other) do
    raise ArgumentError,
          "unique :timestamp must be :inserted_at or :scheduled_at, got: #{inspect(other)}"
  end

  defp validate_on_conflict!(:coalesce), do: :ok
  defp validate_on_conflict!(:error), do: :ok

  defp validate_on_conflict!(other) do
    raise ArgumentError,
          "unique :on_conflict must be :coalesce or :error, got: #{inspect(other)}"
  end
end
