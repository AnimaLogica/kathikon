defmodule Kathikon.Job do
  @moduledoc """
  The `%Kathikon.Job{}` struct: one durable unit of work.

  A job records which worker runs, with which `args`, on which queue, and
  everything that happened to it: its state, attempts, errors, result and
  timestamps. `Kathikon.insert/3` builds and stores jobs. A worker's
  `c:Kathikon.Worker.perform/1` receives the job that is running.

  Jobs are plain structs read from storage. Changing a struct in memory does not
  change the stored job.

  ## Fields

  | Field | Type | Meaning |
  |-------|------|---------|
  | `:id` | `String.t()` | Job id. A random 32-character hex string unless the `:id` option sets it. |
  | `:queue` | `atom()` | Queue the job runs on. Default `:default`. |
  | `:worker` | `module()` | Module that implements `Kathikon.Worker`. |
  | `:args` | `map()` | Argument map passed to the worker. |
  | `:state` | `t:state/0` | Current state, see below. |
  | `:result` | `term()` | Value from `{:ok, value}` (or `:ok`) once `:completed`. `nil` before that, and always `nil` with `result_mode: :discard`. |
  | `:error` | `String.t() \\| nil` | The latest failure reason as a string (the `inspect/2` of the error term). |
  | `:last_error` | `String.t() \\| nil` | Same as `:error` for failures. Also holds the reason of a discard. |
  | `:parent_job_id` | `String.t() \\| nil` | Id of the parent job (batch children, or the `:parent_job_id` option). |
  | `:batch_id` | `String.t() \\| nil` | Id of the batch the job belongs to. |
  | `:rerun_of` | `String.t() \\| nil` | Id of the job this one repeats (`Kathikon.rerun/2`). |
  | `:original_job_id` | `String.t() \\| nil` | Id of the first job in a chain of reruns. |
  | `:claimant` | `t:claimant/0` `\\| nil` | Who claimed the job. `nil` until claimed, and again after a retry or a deferral. |
  | `:priority` | `integer()` | Higher values are claimed first. Default `0`. |
  | `:max_attempts` | `pos_integer()` | Attempts allowed before the job becomes `:dead`. `Kathikon.insert/3` defaults it from `Kathikon.Config.max_attempts/0`. The struct default is `20`. |
  | `:attempts` | `non_neg_integer()` | Attempts that ended in success or failure. A job on its first run has `0`. A `{:sleep, seconds}` return does not count. Default `0`. |
  | `:scheduled_at` | `DateTime.t() \\| nil` | When the job is due. Set for every inserted job: the insert time for an immediate job. |
  | `:available_at` | `DateTime.t() \\| nil` | The job can be claimed from this time on. A retry backoff moves it forward. |
  | `:inserted_at` | `DateTime.t() \\| nil` | When the job was built (UTC). |
  | `:claimed_at` | `DateTime.t() \\| nil` | When the current claim happened. Cleared by a retry or a deferral. |
  | `:started_at` | `DateTime.t() \\| nil` | When the current run started. Cleared by a retry or a deferral. |
  | `:completed_at` | `DateTime.t() \\| nil` | When the job completed or was discarded. |
  | `:failed_at` | `DateTime.t() \\| nil` | When the job failed for the last time and moved to `:dead`. |
  | `:discarded_at` | `DateTime.t() \\| nil` | When the job was discarded. |
  | `:cancelled_at` | `DateTime.t() \\| nil` | When the job was cancelled. |
  | `:node` | `node() \\| nil` | The node that last claimed the job. |
  | `:errors` | `[t:error_entry/0]` | One entry per failed attempt, oldest first. Default `[]`. |
  | `:result_mode` | `:store \\| :discard` | Whether a result is kept. Default `:store`. |

  ## States

  A job is in exactly one of 11 states. `Kathikon.Job.StateMachine` enforces the
  allowed moves between them.

    * `:scheduled` - waiting until `scheduled_at`. The scheduler promoter moves it
      to `:available` when due.
    * `:available` - ready to be claimed.
    * `:claimed` - claimed by a dispatcher, not running yet.
    * `:running` - `perform/1` is executing.
    * `:retryable` - failed with attempts left. Runs again after the backoff in
      `available_at`.
    * `:waiting_for_children` - a batch parent waiting for its child jobs.
    * `:completed` - finished successfully.
    * `:failed` - out of attempts. This state is transient: the job moves on to
      `:dead` in the same step.
    * `:dead` - in the dead-letter queue.
    * `:cancelled` - cancelled with `Kathikon.cancel/2`.
    * `:discarded` - discarded for good, by the worker (`{:discard, reason}`) or
      with `Kathikon.discard_dead/2`.

  Older versions called `:running` by the name `:executing`. Kathikon still reads
  that name and converts it to `:running` (see `normalize/1`).

  ## Fields

  | Field | Type | Meaning | Example |
  |-------|------|---------|---------|
  | `id` | `String.t()` | 32-character hex id, or the `:id` passed to `insert/3` | `"3e5d661fc3e9dd5e93bc89ad71db58e0"` |
  | `queue` | `atom()` | Queue the job runs on | `:emails` |
  | `worker` | `module()` | Module implementing `Kathikon.Worker` | `MyApp.EmailWorker` |
  | `args` | `map()` | Arguments passed to `perform/1` | `%{"to" => "a@b.com"}` |
  | `state` | `atom()` | Current state (see above) | `:available` |
  | `priority` | `integer()` | Higher values are claimed first; not validated | `0` |
  | `max_attempts` | `pos_integer()` | Attempts before the job fails and moves to the dead-letter queue | `20` |
  | `attempts` | `non_neg_integer()` | Attempts made so far; `{:sleep, n}` does not count | `1` |
  | `result` | `term()` | Value from `{:ok, value}`, or `:ok`; `nil` when `result_mode` is `:discard` | `%{sent: true}` |
  | `result_mode` | `:store` or `:discard` | Whether `result` is kept | `:store` |
  | `error`, `last_error` | `String.t()` or `nil` | The latest error, as an inspected string | `":timeout"` |
  | `errors` | `[map()]` | One `%{at:, attempt:, reason:}` map per failed attempt, oldest first | `[%{at: "2026-…Z", attempt: 1, reason: ":timeout"}]` |
  | `parent_job_id`, `batch_id` | `String.t()` or `nil` | Set on batch children | `"a1b2…"` |
  | `rerun_of`, `original_job_id` | `String.t()` or `nil` | Set by `Kathikon.rerun/2`: the job rerun, and the first job in the chain | `"a1b2…"` |
  | `claimant` | `map()` or `nil` | Node, pid and time of the current claim | `%{node: :app@host, ...}` |
  | `node` | `node()` or `nil` | Node that ran the job | `:app@host` |
  | `inserted_at` | `DateTime.t()` | When the job was built | `~U[2026-11-27 10:00:00Z]` |
  | `scheduled_at` | `DateTime.t()` or `nil` | Requested run time | `~U[2026-11-27 11:00:00Z]` |
  | `available_at` | `DateTime.t()` or `nil` | Earliest claim time | `~U[2026-11-27 11:00:00Z]` |
  | `claimed_at`, `started_at`, `completed_at`, `failed_at`, `discarded_at`, `cancelled_at` | `DateTime.t()` or `nil` | Set by the matching transition | `~U[2026-11-27 11:00:01Z]` |

  See `docs/job_lifecycle.md`.

  ## Examples

  A job built for an immediate run, and one built for later:

      iex> job = Kathikon.Job.build(MyApp.ImportWorker, %{"file" => "a.csv"}, queue: :integration)
      iex> {job.queue, job.state, job.attempts, job.errors}
      {:integration, :available, 0, []}
      iex> later = Kathikon.Job.build(MyApp.ImportWorker, %{}, schedule_in: 3600)
      iex> later.state
      :scheduled

  A completed job, as `Kathikon.fetch/1` returns it:

      iex> job = %Kathikon.Job{
      ...>   id: "3f2a9c1e5b7d4e60a1c2d3e4f5061728",
      ...>   queue: :default,
      ...>   worker: MyApp.ReportWorker,
      ...>   args: %{"report_id" => 7},
      ...>   state: :completed,
      ...>   result: %{rows: 3},
      ...>   attempts: 1,
      ...>   max_attempts: 3,
      ...>   inserted_at: ~U[2026-11-28 07:00:00.000000Z],
      ...>   started_at: ~U[2026-11-28 07:00:01.000000Z],
      ...>   completed_at: ~U[2026-11-28 07:00:02.000000Z]
      ...> }
      iex> {job.state, job.result}
      {:completed, %{rows: 3}}
  """

  alias Kathikon.Job.StateMachine

  @enforce_keys [:id, :queue, :worker, :args, :state]
  defstruct [
    :id,
    :queue,
    :worker,
    :args,
    :state,
    :result,
    :error,
    :last_error,
    :parent_job_id,
    :batch_id,
    :rerun_of,
    :original_job_id,
    :claimant,
    priority: 0,
    max_attempts: 20,
    attempts: 0,
    scheduled_at: nil,
    available_at: nil,
    inserted_at: nil,
    claimed_at: nil,
    started_at: nil,
    completed_at: nil,
    failed_at: nil,
    discarded_at: nil,
    cancelled_at: nil,
    node: nil,
    errors: [],
    result_mode: :store
  ]

  @typedoc """
  A job state: one of the 11 states in the moduledoc, or the legacy `:executing`
  (an old name for `:running` that `normalize/1` converts).

  Example: `:available`.
  """
  @type state ::
          :scheduled
          | :available
          | :claimed
          | :running
          | :executing
          | :retryable
          | :waiting_for_children
          | :completed
          | :failed
          | :dead
          | :cancelled
          | :discarded

  @typedoc """
  Who claimed a job, stored in `:claimant`.

    * `:node` - the claiming node.
    * `:pid` - the claiming process as a string (the `inspect/1` of the pid).
    * `:claimed_at` - when the claim happened (UTC).
    * `:dispatcher_id` - identifies the claiming dispatcher. A pid for the built-in
      dispatchers.

  Example:

      %{
        node: :nonode@nohost,
        pid: "#PID<0.357.0>",
        claimed_at: ~U[2026-11-28 07:03:38.506076Z],
        dispatcher_id: self()
      }
  """
  @type claimant :: %{
          node: node(),
          pid: String.t(),
          claimed_at: DateTime.t(),
          dispatcher_id: term()
        }

  @typedoc """
  One failed attempt, an element of `:errors`.

    * `:attempt` - the attempt number, starting at 1.
    * `:at` - when the attempt failed, an ISO 8601 UTC string.
    * `:reason` - the error term as a string (the `inspect/2` of the value the
      worker returned or raised).

  Example:

      %{attempt: 1, at: "2026-11-28T07:00:56.216003Z", reason: ":timeout"}
  """
  @type error_entry :: %{attempt: pos_integer(), at: String.t(), reason: String.t()}

  @typedoc """
  A `%Kathikon.Job{}`. The fields are described in the moduledoc.

  Example:

      %Kathikon.Job{
        id: "3f2a9c1e5b7d4e60a1c2d3e4f5061728",
        queue: :default,
        worker: MyApp.WelcomeEmailWorker,
        args: %{"to" => "ada@example.com"},
        state: :retryable,
        result: nil,
        error: ":smtp_down",
        last_error: ":smtp_down",
        parent_job_id: nil,
        batch_id: nil,
        rerun_of: nil,
        original_job_id: nil,
        claimant: nil,
        priority: 0,
        max_attempts: 5,
        attempts: 1,
        scheduled_at: ~U[2026-11-28 07:00:00.000000Z],
        available_at: ~U[2026-11-28 07:00:06.000000Z],
        inserted_at: ~U[2026-11-28 07:00:00.000000Z],
        claimed_at: nil,
        started_at: nil,
        completed_at: nil,
        failed_at: nil,
        discarded_at: nil,
        cancelled_at: nil,
        node: :nonode@nohost,
        errors: [%{attempt: 1, at: "2026-11-28T07:00:01.000000Z", reason: ":smtp_down"}],
        result_mode: :store
      }
  """
  @type t :: %__MODULE__{
          id: String.t(),
          queue: atom(),
          worker: module(),
          args: map(),
          state: state(),
          result: term(),
          error: term(),
          last_error: term(),
          parent_job_id: String.t() | nil,
          batch_id: String.t() | nil,
          rerun_of: String.t() | nil,
          original_job_id: String.t() | nil,
          claimant: claimant() | map() | nil,
          priority: integer(),
          max_attempts: pos_integer(),
          attempts: non_neg_integer(),
          scheduled_at: DateTime.t() | nil,
          available_at: DateTime.t() | nil,
          inserted_at: DateTime.t() | nil,
          claimed_at: DateTime.t() | nil,
          started_at: DateTime.t() | nil,
          completed_at: DateTime.t() | nil,
          failed_at: DateTime.t() | nil,
          discarded_at: DateTime.t() | nil,
          cancelled_at: DateTime.t() | nil,
          node: node() | nil,
          errors: [error_entry() | map()],
          result_mode: :store | :discard
        }

  @doc false
  def states, do: StateMachine.states() ++ [:executing]

  @doc """
  Builds a job struct from a worker, args and options. Nothing is stored.

  Use `Kathikon.insert/3` to enqueue: it builds the job, stores it and starts the
  queue dispatcher. `build/3` is for tests and tools that need a struct.

  The job starts as `:scheduled` when `:schedule_in` is given or `:schedule_at`
  is in the future, and as `:available` otherwise. `scheduled_at`, `available_at`
  and `inserted_at` are set to the build time for an immediate job.

  ## Arguments

    * `worker` - a module that implements `Kathikon.Worker`.
    * `args` - the argument map.
    * `opts` - a keyword list, see below.

  ## Options

    * `:queue` - atom. Defaults to `:default`.
    * `:priority` - integer. Defaults to `0`.
    * `:max_attempts` - positive integer. Defaults to
      `Kathikon.Config.max_attempts/0`.
    * `:result` - `:store` (default) or `:discard`. Becomes `result_mode`.
    * `:schedule_in` - seconds from now. Any value, including `0`, gives a
      `:scheduled` job.
    * `:schedule_at` - a `DateTime` or `NaiveDateTime` (read in the configured
      timezone). A time in the future gives a `:scheduled` job. A time that is not
      in the future gives an `:available` job whose `scheduled_at` is that time.
      Takes precedence over `:schedule_in`.
    * `:id` - the job id. Defaults to a random 32-character hex string.
    * `:parent_job_id`, `:batch_id`, `:rerun_of`, `:original_job_id` - link ids.
      Default `nil`.

  ## Returns

  A `t:t/0` with `attempts: 0` and `errors: []`.

  ## Raises

  `FunctionClauseError` when `:schedule_at` is not a `DateTime` or
  `NaiveDateTime`, and `MatchError` when it is a naive time that does not exist in
  the configured timezone.

  ## Examples

      iex> job =
      ...>   Kathikon.Job.build(MyApp.WelcomeEmailWorker, %{"to" => "ada@example.com"},
      ...>     queue: :integration,
      ...>     priority: 2,
      ...>     schedule_in: 60
      ...>   )
      iex> {job.state, job.queue, job.priority, job.attempts}
      {:scheduled, :integration, 2, 0}

      iex> job = Kathikon.Job.build(MyApp.ImportWorker, %{}, id: "job-1", max_attempts: 2)
      iex> {job.id, job.state, job.max_attempts, job.result_mode}
      {"job-1", :available, 2, :store}
  """
  @spec build(module(), map(), keyword()) :: t()
  def build(worker, args, opts) do
    now = DateTime.utc_now()
    queue = Keyword.get(opts, :queue, :default)
    priority = Keyword.get(opts, :priority, 0)
    max_attempts = Keyword.get(opts, :max_attempts, Kathikon.Config.max_attempts())
    result_mode = Keyword.get(opts, :result, :store)

    {state, scheduled_at, available_at} = schedule_fields(opts, now)

    %__MODULE__{
      id: Keyword.get(opts, :id) || generate_id(),
      queue: queue,
      worker: worker,
      args: args,
      state: state,
      priority: priority,
      max_attempts: max_attempts,
      attempts: 0,
      scheduled_at: scheduled_at,
      available_at: available_at,
      inserted_at: now,
      errors: [],
      result_mode: result_mode,
      original_job_id: Keyword.get(opts, :original_job_id),
      rerun_of: Keyword.get(opts, :rerun_of),
      parent_job_id: Keyword.get(opts, :parent_job_id),
      batch_id: Keyword.get(opts, :batch_id)
    }
  end

  @doc """
  Returns `true` when the job can be claimed at `now`.

  A job is claimable when its state is `:available` or `:retryable` and its
  `available_at` is set and not after `now`.

  ## Arguments

    * `job` - a `t:t/0`.
    * `now` - a `DateTime`, usually `DateTime.utc_now/0`.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.ImportWorker, %{}, [])
      iex> Kathikon.Job.claimable?(job, DateTime.utc_now())
      true

      iex> scheduled = Kathikon.Job.build(MyApp.ImportWorker, %{}, schedule_in: 3600)
      iex> Kathikon.Job.claimable?(scheduled, DateTime.utc_now())
      false

  A retryable job is claimable once its backoff has passed:

      iex> job = Kathikon.Job.build(MyApp.ImportWorker, %{}, [])
      iex> retryable = %{job | state: :retryable, available_at: DateTime.add(job.available_at, 5, :second)}
      iex> Kathikon.Job.claimable?(retryable, job.available_at)
      false
      iex> Kathikon.Job.claimable?(retryable, DateTime.add(job.available_at, 5, :second))
      true
  """
  @spec claimable?(t(), DateTime.t()) :: boolean()
  def claimable?(%__MODULE__{state: state, available_at: available_at}, now) do
    state in [:available, :retryable] and
      available_at != nil and
      DateTime.compare(available_at, now) != :gt
  end

  @doc """
  Converts the legacy state `:executing` to `:running`.

  A job in any other state is returned unchanged. Storage applies this when it
  writes and reads jobs.

  ## Arguments

    * `job` - a `t:t/0`.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.ImportWorker, %{}, [])
      iex> Kathikon.Job.normalize(%{job | state: :executing}).state
      :running
      iex> Kathikon.Job.normalize(job).state
      :available
  """
  @spec normalize(t()) :: t()
  def normalize(%__MODULE__{state: :executing} = job), do: %{job | state: :running}
  def normalize(%__MODULE__{} = job), do: job

  @doc """
  Returns the retry backoff in seconds after the given failed attempt.

  The delay is `attempt * attempt * 5` seconds, capped at 86,400 (one day). An
  `attempt` of `0` or less gives `1`.

  ## Arguments

    * `attempt` - the number of the attempt that failed, an integer.

  ## Examples

      iex> Kathikon.Job.backoff_seconds(1)
      5
      iex> Kathikon.Job.backoff_seconds(3)
      45
      iex> Kathikon.Job.backoff_seconds(0)
      1
      iex> Kathikon.Job.backoff_seconds(1_000)
      86_400
  """
  @spec backoff_seconds(integer()) :: pos_integer()
  def backoff_seconds(attempt) when attempt <= 0, do: 1

  def backoff_seconds(attempt) do
    min(trunc(:math.pow(attempt, 2) * 5), 86_400)
  end

  @doc false
  def to_record(%__MODULE__{} = job) do
    {:kathikon_jobs, job.id, :erlang.term_to_binary(normalize(job))}
  end

  @doc false
  def decode_payload(binary) when is_binary(binary) do
    binary
    |> :erlang.binary_to_term([:safe])
    |> normalize()
  end

  @doc false
  def from_record({:kathikon_jobs, id, binary}) when is_binary(binary) do
    job = decode_payload(binary)
    %{job | id: id}
  end

  @doc """
  Converts a job to a plain map.

  The map has one atom key per struct field (without `:__struct__`), plus
  `:attempt` with the value of `:attempts`. A legacy `:executing` state is
  converted to `:running`. `Kathikon.status/1` and the dashboards use this form.

  ## Arguments

    * `job` - a `t:t/0`.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.ImportWorker, %{"file" => "a.csv"}, id: "job-1")
      iex> map = Kathikon.Job.to_map(job)
      iex> {map.id, map.state, map.args, map.attempt}
      {"job-1", :available, %{"file" => "a.csv"}, 0}
      iex> Map.has_key?(map, :__struct__)
      false
  """
  @spec to_map(t()) :: %{atom() => term()}
  def to_map(%__MODULE__{} = job) do
    job
    |> normalize()
    |> Map.from_struct()
    |> Map.put(:attempt, job.attempts)
  end

  @doc """
  Returns the history events of a job from storage.

  This is `Kathikon.history/1` under another name. Prefer that function in
  application code.

  ## Arguments

    * `job_id` - the job id, a string.

  ## Returns

    * `{:ok, events}` - a list of `t:Kathikon.history_event/0`, oldest first.
    * `{:error, reason}` - the storage backend failed.

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.ImportWorker, %{})
      iex> {:ok, events} = Kathikon.Job.history(job.id)
      iex> Enum.map(events, & &1.event)
      [:inserted]
  """
  @spec history(String.t()) :: {:ok, [Kathikon.history_event()]} | {:error, term()}
  def history(job_id) when is_binary(job_id) do
    Kathikon.Storage.list_history(job_id)
  end

  defp schedule_fields(opts, now) do
    cond do
      schedule_at = Keyword.get(opts, :schedule_at) ->
        {:ok, at_utc} = Kathikon.Timezone.normalize_schedule_at(schedule_at)

        if DateTime.compare(at_utc, now) == :gt do
          {:scheduled, at_utc, at_utc}
        else
          {:available, at_utc, now}
        end

      schedule_in = Keyword.get(opts, :schedule_in) ->
        at = DateTime.add(now, schedule_in, :second)
        {:scheduled, at, at}

      true ->
        {:available, now, now}
    end
  end

  defp generate_id do
    Base.encode16(:crypto.strong_rand_bytes(16), case: :lower)
  end
end
