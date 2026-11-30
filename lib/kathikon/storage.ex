defmodule Kathikon.Storage do
  @moduledoc """
  The storage behaviour for job persistence, and the facade that forwards to the configured backend.

  Application code does not call this module. It uses `Kathikon.insert/3` and the
  management functions in `Kathikon`. This module is for three audiences:

    * backend authors, who implement the callbacks to persist jobs somewhere else;
    * tools and scripts that need to read or write jobs below the public API;
    * tests, which reset storage between examples.

  Every runtime process (dispatchers, the scheduler promoter, the pruner, the batch
  coordinator) reaches storage through the functions in this module. Each function
  forwards to the backend module and returns what the backend returns.

  ## Backends

  Two backends ship with Kathikon:

    * `Kathikon.Storage.Mnesia`, the default. Node-local, needs no setup.
    * `Kathikon.Storage.Ecto`, for PostgreSQL, MySQL and SQLite. Shared by every node that reaches the database.

  Select one with:

      config :kathikon, storage_backend: Kathikon.Storage.Ecto

  `backend/0` returns the module in effect. `backend/1` sets it at runtime.
  `set_test_backend!/1` and `with_backend/2` override it for the calling process only.

  ## The contract

  A backend is a module with `@behaviour Kathikon.Storage`. The contract has these parts.

    * **Atomicity.** Every callback that changes a job, and every callback that changes
      more than one record (a job and its history event, a batch and its children), is
      all-or-nothing. A reader never sees a half-applied transition. Two callers racing
      on the same job never both succeed: one gets an error.
    * **History.** Each state transition writes one history event in the same atomic
      step as the job change. See `t:history_event/0`.
    * **Claims.** `c:claim_available_jobs/3` and `c:claim_and_start_available_jobs/3`
      hand a given job to exactly one caller, even when callers run on different nodes.
    * **Return shape.** Callbacks return `{:ok, value}` or `{:error, reason}`. Jobs are
      returned as `t:Kathikon.Job.t/0` structs. Callbacks that cannot fail return the
      bare value (`:ok`, a list, a count).
    * **Payload fidelity.** Job terms (args, results, errors) come back exactly as they
      were stored: atoms, tuples, structs and `DateTime` microseconds survive.

  ### Error reasons

  These reasons are shared by the built-in backends. A custom backend should use the
  same values, because callers match on them.

    * `:not_found` - no record with that id.
    * `{:not_found, id}` - `c:update/1` only, when the job is missing.
    * `{:already_exists, id}` - a job with that id is already stored.
    * `{:invalid_state, state}` - the operation does not apply to a job in `state`.
    * `{:invalid_transition, from, to}` - the state machine (`Kathikon.Job.StateMachine`)
      rejects the move.
    * `:already_claimed` and `:not_claimable` - see `c:claim_job/2`.
    * `:unique` - a duplicate was rejected because `on_conflict: :error`.
    * `:closed` - the batch no longer accepts children.

  ### Required and optional callbacks

  `c:setup/0`, `c:clear_jobs!/0`, `c:reset!/0`, `c:insert_job/1`, `c:get_job/1`,
  `c:update_job/2`, `c:claim_job/2`, `c:claim_available_jobs/3`, `c:complete_job/3`,
  `c:fail_job/3`, `c:retry_job/2`, `c:discard_job/3`, `c:cancel_job/3`,
  `c:list_jobs/1`, `c:insert_history_event/2`, `c:list_history/1`,
  `c:move_to_dead_letter/3` and `c:list_dead_jobs/1` are required.

  The rest are optional in the behaviour, but the runtime calls most of them. The
  facade handles three omissions by falling back. For every other omitted callback the
  facade function raises `UndefinedFunctionError` when it is called.

  | Optional callback | Used by | When a backend omits it |
  |-------------------|---------|-------------------------|
  | `c:insert/1` | `Kathikon.insert/3`, `insert_jobs/2` fallback | `UndefinedFunctionError` |
  | `c:insert_unique/2` | `Kathikon.insert/3` with `unique:` | falls back to `c:insert/1`: uniqueness is not enforced |
  | `c:insert_jobs/2` | `Kathikon.insert_many/2`, `Kathikon.Batch.append/3` | falls back to one `c:insert/1` per job: uniqueness, history, `:chunk_size` and `:batch_id` are ignored |
  | `c:list_jobs_page/1` | dashboard | falls back to `c:list_jobs/1` plus in-memory filtering, sorting and paging |
  | `c:fetch/1`, `c:all/0` | `Kathikon.fetch/1`, `Kathikon.all/0`, `Kathikon.Batch` | `UndefinedFunctionError` |
  | `c:update/1`, `c:claim/2` | tests and tools only | `UndefinedFunctionError` |
  | `c:start_job/3` | `Kathikon.claim/2` | `UndefinedFunctionError` |
  | `c:claim_and_start_available_jobs/3` | dispatchers, `Kathikon.claim_available/2` | `UndefinedFunctionError`: queues cannot run |
  | `c:defer_job/3` | dispatchers, for `{:sleep, seconds}` results | `UndefinedFunctionError` |
  | `c:promote_scheduled/1` | the scheduler promoter | `UndefinedFunctionError`: scheduled jobs never become available |
  | `c:prunable_jobs/1`, `c:delete/1` | the pruner, the dashboard | `UndefinedFunctionError` |
  | `c:prune/2` | the pruner | the pruner falls back to `c:prunable_jobs/1` and `c:delete/1`, which load every prunable job at once |
  | batch callbacks | `Kathikon.Batch` | `UndefinedFunctionError`: batches cannot run |
  | schedule callbacks | the built-in scheduler (`Kathikon.Scheduler.schedule/3` with `:cron`) | `UndefinedFunctionError`: recurring schedules cannot run |

  The batch callbacks are `c:open_batch/2`, `c:close_batch/1`, `c:start_batch/3`,
  `c:record_batch_appended/2`, `c:record_batch_child_finished/1`, `c:write_batch/1`,
  `c:fetch_batch/1` and `c:list_batches/0`. The schedule callbacks are
  `c:write_schedule/1`, `c:fetch_schedule/1`, `c:delete_schedule/1` and
  `c:list_schedules/0`. `c:lock_schedule/2` is optional on its own: without it, cron
  runs fire through a read, call and write with no lock, which is safe only when one
  node runs the cron tick.

  ## Writing a backend

  The module below keeps every job in one `Agent`, so each operation is serialized and
  therefore atomic. It implements the required callbacks and the optional ones a queue
  needs to run (it omits batches and schedules). It is a teaching sketch, not a
  production store: it forgets everything when the node stops.

  ```elixir
  defmodule MyApp.MemoryStorage do
    @behaviour Kathikon.Storage

    alias Kathikon.Job
    alias Kathikon.Job.StateMachine

    @terminal [:completed, :cancelled, :discarded]

    # -- lifecycle ---------------------------------------------------------

    @impl true
    def setup do
      case Agent.start(&empty/0, name: __MODULE__) do
        {:ok, _pid} -> :ok
        {:error, {:already_started, _pid}} -> :ok
      end
    end

    @impl true
    def clear_jobs!, do: Agent.update(__MODULE__, fn _state -> empty() end)

    @impl true
    def reset!, do: clear_jobs!()

    # -- inserting and reading ---------------------------------------------

    @impl true
    def insert_job(%Job{} = job) do
      atomically(fn state ->
        if Map.has_key?(state.jobs, job.id) do
          {{:error, {:already_exists, job.id}}, state}
        else
          {{:ok, job.id}, store(state, job, :inserted, nil, %{queue: job.queue})}
        end
      end)
    end

    @impl true
    def insert(%Job{} = job) do
      with {:ok, id} <- insert_job(job), do: get_job(id)
    end

    @impl true
    def get_job(id), do: atomically(fn state -> {found(state.jobs, id), state} end)

    @impl true
    def fetch(id), do: get_job(id)

    @impl true
    def update_job(id, changes) do
      modify(id, fn job -> {:ok, struct(job, changes), nil, %{}} end)
    end

    @impl true
    def list_jobs(opts) do
      queue = Keyword.get(opts, :queue)
      state = Keyword.get(opts, :state)

      jobs =
        Enum.filter(all(), fn job ->
          (is_nil(queue) or job.queue == queue) and (is_nil(state) or job.state == state)
        end)

      {:ok, jobs}
    end

    @impl true
    def list_dead_jobs(opts), do: list_jobs(Keyword.put(opts, :state, :dead))

    @impl true
    def all, do: Agent.get(__MODULE__, fn state -> Map.values(state.jobs) end)

    # -- claiming and running ----------------------------------------------

    @impl true
    def claim_job(id, claimant) do
      now = DateTime.utc_now()

      modify(id, fn job ->
        cond do
          job.state == :claimed -> {:error, :already_claimed}
          not Job.claimable?(job, now) -> {:error, :not_claimable}
          true -> {:ok, claimed(job, claimant, now), :claimed, claimant}
        end
      end)
    end

    @impl true
    def claim_available_jobs(queue, limit, claimant) do
      claim_next(queue, limit, claimant, false)
    end

    @impl true
    def claim_and_start_available_jobs(queue, limit, claimant) do
      claim_next(queue, limit, claimant, true)
    end

    @impl true
    def start_job(%Job{id: id}, claimant, now) do
      move(id, :running, :started, claimant, started_at: now)
    end

    # -- finishing ---------------------------------------------------------

    @impl true
    def complete_job(id, result, metadata) do
      move(id, :completed, :completed, metadata, result: result, completed_at: DateTime.utc_now())
    end

    @impl true
    def fail_job(id, error, metadata) do
      now = DateTime.utc_now()

      modify(id, fn job ->
        attempt = Map.get(metadata, :attempt, job.attempts + 1)
        reason = inspect(error)
        errors = job.errors ++ [%{at: DateTime.to_iso8601(now), attempt: attempt, reason: reason}]
        failed = struct(job, attempts: attempt, last_error: reason, errors: errors)

        cond do
          job.state not in [:running, :waiting_for_children] ->
            {:error, {:invalid_state, job.state}}

          attempt >= job.max_attempts ->
            {:ok, struct(failed, state: :dead, failed_at: now), :moved_to_dead, metadata}

          true ->
            backoff = Job.backoff_seconds(attempt)
            at = DateTime.add(now, backoff, :second)
            retry = struct(failed, state: :retryable, available_at: at, claimant: nil)
            {:ok, retry, :failed, Map.put(metadata, :backoff, backoff)}
        end
      end)
    end

    @impl true
    def retry_job(id, opts) do
      seconds = Keyword.get(opts, :in, 0)
      at = DateTime.add(DateTime.utc_now(), seconds, :second)
      target = if seconds > 0, do: :scheduled, else: :available
      changes = [scheduled_at: if(target == :scheduled, do: at), available_at: at, claimant: nil]
      move(id, target, :retry_scheduled, %{in: seconds}, changes)
    end

    @impl true
    def defer_job(id, scheduled_at, metadata) do
      changes = [scheduled_at: scheduled_at, available_at: scheduled_at, claimant: nil]
      move(id, :scheduled, :deferred, metadata, changes)
    end

    @impl true
    def discard_job(id, reason, metadata) do
      changes = [discarded_at: DateTime.utc_now(), last_error: inspect(reason)]
      move(id, :discarded, :discarded, Map.put(metadata, :reason, reason), changes)
    end

    @impl true
    def cancel_job(id, reason, metadata) do
      changes = [cancelled_at: DateTime.utc_now()]
      move(id, :cancelled, :cancelled, Map.put(metadata, :reason, reason), changes)
    end

    @impl true
    def move_to_dead_letter(id, reason, metadata) do
      modify(id, fn job ->
        if job.state in [:failed, :running] do
          dead =
            struct(job, state: :dead, last_error: inspect(reason), failed_at: DateTime.utc_now())

          {:ok, dead, :moved_to_dead, Map.put(metadata, :reason, reason)}
        else
          {:error, {:invalid_state, job.state}}
        end
      end)
    end

    # -- history -----------------------------------------------------------

    @impl true
    def insert_history_event(_job_id, event) do
      Agent.update(__MODULE__, fn state -> %{state | history: [event | state.history]} end)
    end

    @impl true
    def list_history(job_id) do
      events =
        Agent.get(__MODULE__, fn state -> Enum.filter(state.history, &(&1.job_id == job_id)) end)

      {:ok, Enum.sort_by(events, & &1.inserted_at, DateTime)}
    end

    # -- scheduling and pruning --------------------------------------------

    @impl true
    def promote_scheduled(now) do
      atomically(fn state ->
        due = Enum.filter(Map.values(state.jobs), &due?(&1, now))

        state =
          Enum.reduce(due, state, fn job, acc ->
            promoted = struct(job, state: :available, available_at: now)
            store(acc, promoted, :scheduled, :scheduled, %{})
          end)

        {length(due), state}
      end)
    end

    @impl true
    def prunable_jobs(cutoff) do
      Enum.filter(all(), fn job ->
        finished_at = job.completed_at || job.discarded_at || job.cancelled_at || job.inserted_at
        job.state in @terminal and DateTime.compare(finished_at, cutoff) != :gt
      end)
    end

    @impl true
    def delete(id) do
      Agent.update(__MODULE__, fn state ->
        %{jobs: Map.delete(state.jobs, id), history: Enum.reject(state.history, &(&1.job_id == id))}
      end)
    end

    # -- helpers -----------------------------------------------------------

    defp empty, do: %{jobs: %{}, history: []}

    defp atomically(fun), do: Agent.get_and_update(__MODULE__, fun)

    defp found(jobs, id) do
      case Map.fetch(jobs, id) do
        {:ok, job} -> {:ok, job}
        :error -> {:error, :not_found}
      end
    end

    # Writes the job and, when `event` is not nil, one history event for the move.
    defp store(state, job, event, from_state, metadata) do
      state = %{state | jobs: Map.put(state.jobs, job.id, job)}
      if event, do: record(state, job, event, from_state, metadata), else: state
    end

    defp record(state, job, event, from_state, metadata) do
      entry = %{
        id: Base.encode16(:crypto.strong_rand_bytes(8), case: :lower),
        job_id: job.id,
        event: event,
        from_state: from_state,
        to_state: job.state,
        metadata: metadata,
        inserted_at: DateTime.utc_now()
      }

      %{state | history: [entry | state.history]}
    end

    # `fun` gets the stored job and returns `{:ok, job, event, metadata}` or `{:error, reason}`.
    defp modify(id, fun) do
      atomically(fn state ->
        with {:ok, job} <- found(state.jobs, id),
             {:ok, changed, event, metadata} <- fun.(job) do
          {{:ok, changed}, store(state, changed, event, job.state, metadata)}
        else
          {:error, _reason} = error -> {error, state}
        end
      end)
    end

    defp move(id, target, event, metadata, changes) do
      modify(id, fn job ->
        if StateMachine.allowed?(job.state, target) do
          {:ok, struct(job, [state: target] ++ changes), event, metadata}
        else
          {:error, {:invalid_state, job.state}}
        end
      end)
    end

    defp claim_next(queue, limit, claimant, start?) do
      atomically(fn state ->
        now = DateTime.utc_now()

        due =
          state.jobs
          |> Map.values()
          |> Enum.filter(&(&1.queue == queue and Job.claimable?(&1, now)))
          |> Enum.sort_by(&{-&1.priority, DateTime.to_unix(&1.available_at, :microsecond)})
          |> Enum.take(limit)

        {jobs, state} =
          Enum.map_reduce(due, state, fn job, acc ->
            claimed = claimed(job, claimant, now)
            acc = store(acc, claimed, :claimed, job.state, claimant)
            if start?, do: start(acc, claimed, claimant, now), else: {claimed, acc}
          end)

        {{:ok, jobs}, state}
      end)
    end

    defp start(state, claimed, claimant, now) do
      running = struct(claimed, state: :running, started_at: now)
      {running, store(state, running, :started, :claimed, claimant)}
    end

    defp claimed(job, claimant, now) do
      struct(job, state: :claimed, claimed_at: now, claimant: claimant)
    end

    defp due?(job, now) do
      job.state == :scheduled and DateTime.compare(job.scheduled_at, now) != :gt
    end
  end
  ```

  The example leaves out several details the built-in backends handle: `result_mode`,
  the extra `:failed` history event before `:moved_to_dead`, idempotent re-claims, and
  batches and schedules. `Kathikon.Storage.Mnesia` is the full reference.

  Enable the backend with `config :kathikon, storage_backend: MyApp.MemoryStorage`.
  A backend that needs its own process (a database pool, for example) must have that
  process running before `c:setup/0` is called. With such a backend, set
  `config :kathikon, autostart: false` and add `Kathikon` to your supervision tree
  after the process, as described in `Kathikon.Application`.

  ## Using the facade

  The facade functions below run on whichever backend is configured. This example runs
  on the default Mnesia backend:

      iex> alias Kathikon.{Job, Storage}
      iex> job = Job.build(MyApp.EmailWorker, %{"to" => "a@b.com"}, queue: :default)
      iex> {:ok, stored} = Storage.insert(job)
      iex> stored.state
      :available
      iex> {:ok, [claimed]} = Storage.claim_available_jobs(:default, 1, %{dispatcher_id: self()})
      iex> {claimed.id == job.id, claimed.state}
      {true, :claimed}

  See `docs/storage.md`.
  """

  alias Kathikon.Job

  @backend_key :storage_backend
  @storage_override {:kathikon, :storage_override}

  @typedoc """
  A job passed to `c:insert_job/1`.

  Either a `t:Kathikon.Job.t/0` struct or a map with the same keys, which the backend
  converts to a struct. Kathikon itself always passes structs.

  Example: `Kathikon.Job.build(MyApp.EmailWorker, %{"to" => "a@b.com"}, queue: :default)`.
  """
  @type job :: Job.t() | map()

  @typedoc """
  Identifies who claims a job. Stored on the job as `claimant` and as the metadata of
  the `:claimed` and `:started` history events.

  Fields:

    * `:node` - the node that will run the job. Default when absent: `node()`.
      The backend copies it to the job's `node` field.
    * `:pid` - the claiming process as a string, for diagnostics.
    * `:claimed_at` - when the claim was made.
    * `:dispatcher_id` - any term that identifies the claiming dispatcher. A repeated
      `c:claim_job/2` from the same `:dispatcher_id` is idempotent; a different one gets
      `{:error, :already_claimed}`.

  Dispatchers and `Kathikon.claim/2` always set all four fields. Backends read only
  `:node` and `:dispatcher_id`.

  Example:

      %{
        node: :"app@host",
        pid: "#PID<0.250.0>",
        claimed_at: ~U[2026-01-01 12:00:00.000000Z],
        dispatcher_id: self()
      }
  """
  @type claimant :: %{
          optional(:node) => node(),
          optional(:pid) => String.t(),
          optional(:claimed_at) => DateTime.t(),
          optional(:dispatcher_id) => term()
        }

  @typedoc """
  Free-form data that describes why a transition happened.

  The backend stores the map as the `metadata` of the history event. Callbacks add keys:
  `:reason` (`c:cancel_job/3`, `c:discard_job/3`, `c:move_to_dead_letter/3`, and the
  `:failed` event of an exhausted `c:fail_job/3`) and `:backoff` (`c:fail_job/3` when it
  schedules a retry).

  Keys the backend reads:

    * `:attempt` - `c:complete_job/3` stores it as the job's `attempts`. `c:fail_job/3`
      uses it as the attempt number that just failed.

  Dispatchers pass `:queue`, `:job_id`, `:worker`, `:node`, `:state`, `:attempt` and
  `:duration`, and may add `:force_retry` or `:seconds`. The built-in backends store
  these keys and ignore every other key.

  Example: `%{attempt: 1, duration: 1_200_000, queue: :default}`.
  """
  @type metadata :: map()

  @typedoc """
  A prepared uniqueness request, passed to `c:insert_unique/2` and to
  `c:insert_jobs/2` through the `:unique_opts` option.

  Kathikon computes the fingerprint before it calls storage, so a backend never runs
  user code. Fields:

    * `:fingerprint` - a lower-case hex SHA-256 string that identifies "the same job".
      It is derived from the worker module and the uniqueness criteria.
    * `:period` - the window in seconds (a positive integer), or `:infinity` for no
      expiry.
    * `:timestamp` - which job timestamp anchors the window: `:inserted_at`, or
      `:scheduled_at` (falls back to `inserted_at` for a job that has no `scheduled_at`).
    * `:states` - the job states that count as a conflict, a non-empty list of atoms.
      The default set is `:scheduled`, `:available`, `:claimed`, `:running`,
      `:retryable`, `:waiting_for_children` and `:completed`.
    * `:on_conflict` - `:coalesce` returns the existing job; `:error` returns
      `{:error, :unique}`.

  A stored job conflicts when it has the same fingerprint, its state is in `:states`,
  and the time since its anchor timestamp is less than `:period` seconds.

  Example:

      %{
        fingerprint: "5e884898da28047151d0e56f8dc6292773603d0d6aabbdd62a11ef721d1542d8",
        period: 60,
        timestamp: :inserted_at,
        states: [:available, :running, :completed],
        on_conflict: :coalesce
      }
  """
  @type unique :: %{
          fingerprint: String.t(),
          period: pos_integer() | :infinity,
          timestamp: :inserted_at | :scheduled_at,
          states: [atom()],
          on_conflict: :coalesce | :error
        }

  @typedoc """
  The result of `c:insert_jobs/2`.

    * `:ids` - one id per input job that was written or coalesced onto an existing job,
      in input order. A coalesced job contributes the id of the job already stored, so
      the list can hold an id twice and can hold ids that are not in the input.
    * `:errors` - `{index, reason}` for each input job that was not written, where
      `index` is the job's zero-based position in the input list. Reasons are
      `{:already_exists, id}` and `:unique`.

  Example: `%{ids: ["0c1e5e1f7a9b4c2d8e3f6a1b2c3d4e5f"], errors: [{1, {:already_exists, "ab12"}}]}`.
  """
  @type insert_jobs_result :: %{
          ids: [String.t()],
          errors: [{non_neg_integer(), term()}]
        }

  @typedoc """
  The map a caller passes to `c:write_batch/1`, `c:open_batch/2` and `c:start_batch/3`.

  Only `:batch_id` is required by the built-in backends. `Kathikon.Batch` passes every
  field of `t:batch/0`. A backend stores the map as given (after adding the defaults
  that `c:open_batch/2` and `c:start_batch/3` describe) and does not validate the other
  keys.

  Example: `%{batch_id: "7a1f0c9e2b3d4a56", status: :loading}`.
  """
  @type batch_attrs :: %{required(:batch_id) => String.t(), optional(atom()) => term()}

  @typedoc """
  A batch coordination record. `Kathikon.Batch` builds it and the backend stores it
  without interpreting most fields. Fields:

    * `:batch_id` - the batch id.
    * `:parent_job_id` - the job that waits for the children.
    * `:status` - `:loading` (children are still being added), `:running` (sealed,
      children running), `:completed` or `:failed`.
    * `:success_count`, `:failure_count`, `:cancelled_count` - finished children by
      outcome. Counters change in `c:record_batch_child_finished/1`.
    * `:success_policy` - `:all_succeeded` (no failed or cancelled child),
      `:allow_partial` (at least one success), or `{:at_least, n}` (at least `n`
      successes). The backend evaluates it to produce a `t:batch_intent/0`.
    * `:on_complete` - `{worker, args}` to enqueue when the batch succeeds, or `nil`.
      The backend stores it. `Kathikon.Batch` acts on it.
    * `:created_at`, `:completed_at` - timestamps. `completed_at` is `nil` until the
      batch finishes.
    * `:metadata` - a free-form map.
    * `:queue` - the default queue for children.
    * `:child_job_ids` - ids of the children added so far.
    * `:pending_count` - children added and not finished.
    * `:expected_count` - children added, fixed when the batch is sealed.

  Example:

      %{
        batch_id: "7a1f0c9e2b3d4a56",
        parent_job_id: "0c1e5e1f7a9b4c2d8e3f6a1b2c3d4e5f",
        status: :running,
        success_count: 1,
        failure_count: 0,
        cancelled_count: 0,
        success_policy: :all_succeeded,
        on_complete: {MyApp.ReduceWorker, %{}},
        created_at: ~U[2026-01-01 12:00:00.000000Z],
        completed_at: nil,
        metadata: %{},
        queue: :default,
        child_job_ids: ["a1", "b2"],
        pending_count: 1,
        expected_count: 2
      }
  """
  @type batch :: %{
          batch_id: String.t(),
          parent_job_id: String.t(),
          status: :loading | :running | :completed | :failed,
          success_count: non_neg_integer(),
          failure_count: non_neg_integer(),
          cancelled_count: non_neg_integer(),
          success_policy: :all_succeeded | :allow_partial | {:at_least, pos_integer()},
          on_complete: {module(), map()} | nil,
          created_at: DateTime.t(),
          completed_at: DateTime.t() | nil,
          metadata: map(),
          queue: atom(),
          child_job_ids: [String.t()],
          pending_count: non_neg_integer(),
          expected_count: non_neg_integer()
        }

  @typedoc """
  The outcome of `c:close_batch/1` and `c:record_batch_child_finished/1`.

  The backend updates the batch counters and reports what the caller must do next. It
  does not finish the parent job.

    * `{:ok, :pending, batch}` - the batch is still `:loading` or has pending children.
    * `{:ok, :complete, batch, parent}` - sealed, no pending children, and the success
      policy is met. The caller completes `parent` and enqueues `:on_complete`.
    * `{:ok, :fail, batch, parent}` - sealed, no pending children, and the success
      policy is not met. The caller fails `parent`.
    * `{:ok, :already_finished}` - the batch had no pending children or was not
      `:loading` or `:running`.
    * `{:ok, :ignored}` - the child has no `batch_id`.
    * `{:error, reason}` - for example `{:error, :not_found}`.

  Example: `{:ok, :pending, batch}`, where `batch` is a `t:batch/0`.
  """
  @type batch_intent ::
          {:ok, :pending, batch()}
          | {:ok, :complete, batch(), Job.t()}
          | {:ok, :fail, batch(), Job.t()}
          | {:ok, :already_finished}
          | {:ok, :ignored}
          | {:error, term()}

  @typedoc """
  A recurring-schedule registration for the built-in scheduler. Backends store the map
  and key it by `:id`. Fields:

    * `:id` - the schedule id (required).
    * `:worker` - the worker module to enqueue.
    * `:args` - the args for each enqueued job.
    * `:cron` - a cron expression string.
    * `:queue` - the queue for each enqueued job.
    * `:opts` - extra `Kathikon.insert/3` options (keyword list).
    * `:inserted_at` - when the schedule was registered.
    * `:last_fired_at` - when it last enqueued a job, or `nil`.

  Example:

      %{
        id: "nightly-digest",
        worker: MyApp.DigestWorker,
        args: %{},
        cron: "0 3 * * *",
        queue: :default,
        opts: [],
        inserted_at: ~U[2026-01-01 12:00:00.000000Z],
        last_fired_at: nil
      }
  """
  @type schedule :: %{
          required(:id) => String.t(),
          optional(:worker) => module(),
          optional(:args) => term(),
          optional(:cron) => String.t(),
          optional(:queue) => atom(),
          optional(:opts) => keyword(),
          optional(:inserted_at) => DateTime.t(),
          optional(:last_fired_at) => DateTime.t() | nil
        }

  @typedoc """
  One durable lifecycle record for a job. Fields:

    * `:id` - the event id, unique per event.
    * `:job_id` - the job the event belongs to.
    * `:event` - what happened: `:inserted`, `:claimed`, `:started`, `:completed`,
      `:failed`, `:moved_to_dead`, `:retry_scheduled`, `:deferred`, `:scheduled`
      (promoted to available), `:cancelled`, `:discarded`, `:batch_started`,
      `:child_created`, `:batch_completed` or `:rerun_requested`.
    * `:from_state`, `:to_state` - the job states around the event. `from_state` is
      `nil` for `:inserted`.
    * `:metadata` - a `t:metadata/0` map.
    * `:inserted_at` - when the event happened. `c:list_history/1` returns events in
      this order, oldest first.

  Example:

      %{
        id: "5f3a9c1d2b4e6a70",
        job_id: "0c1e5e1f7a9b4c2d8e3f6a1b2c3d4e5f",
        event: :completed,
        from_state: :running,
        to_state: :completed,
        metadata: %{attempt: 1},
        inserted_at: ~U[2026-01-01 12:00:00.000000Z]
      }
  """
  @type history_event :: %{
          id: String.t(),
          job_id: String.t(),
          event: atom(),
          from_state: atom() | nil,
          to_state: atom() | nil,
          metadata: metadata(),
          inserted_at: DateTime.t()
        }

  # -- lifecycle callbacks ------------------------------------------------

  @doc """
  Prepares the backend so the other callbacks work: creates tables, checks the schema.

  Returns `:ok`. Must be idempotent, because Kathikon calls it at application start and
  tests call it again. Raises when the backend cannot be prepared (for example, missing
  tables or an unreachable database).

  ```elixir
  :ok = Kathikon.Storage.setup()
  ```
  """
  @callback setup() :: :ok

  @doc """
  Deletes every record the backend owns: jobs, history, batches and schedules.

  Returns `:ok`. The tables or schema stay in place. Used between tests and by
  management tools.

  ```elixir
  :ok = Kathikon.Storage.clear_jobs!()
  ```
  """
  @callback clear_jobs!() :: :ok

  @doc """
  Returns the backend to a clean, ready state.

  Returns `:ok`. A backend that owns its schema may drop and recreate it. A backend
  whose schema belongs to the host application (such as `Kathikon.Storage.Ecto`) only
  empties it. After this call `c:setup/0` has run.

  ```elixir
  :ok = Kathikon.Storage.reset!()
  ```
  """
  @callback reset!() :: :ok

  # -- insert, read, update callbacks --------------------------------------

  @doc """
  Writes a new job and its `:inserted` history event, atomically.

  ## Arguments

    * `job` - a `t:job/0`. Legacy state `:executing` is normalized to `:running`.

  ## Returns

    * `{:ok, id}` - the id of the stored job.
    * `{:error, {:already_exists, id}}` - a job with that id exists. Nothing is written.

  ```elixir
  job = Kathikon.Job.build(MyApp.EmailWorker, %{"to" => "a@b.com"}, [])
  {:ok, id} = Kathikon.Storage.insert_job(job)
  ```
  """
  @callback insert_job(job()) :: {:ok, String.t()} | {:error, term()}

  @doc """
  Optional. Like `c:insert_job/1` but returns the stored job.

  ## Arguments

    * `job` - a `t:Kathikon.Job.t/0`.

  ## Returns

    * `{:ok, job}` - the stored job.
    * `{:error, {:already_exists, id}}` - a job with that id exists.

  `Kathikon.insert/3` goes through this callback. Omitting it makes the facade function
  raise `UndefinedFunctionError`.

  ```elixir
  {:ok, %Kathikon.Job{state: :available}} = Kathikon.Storage.insert(job)
  ```
  """
  @callback insert(Job.t()) :: {:ok, Job.t()} | {:error, term()}

  @doc """
  Reads one job.

  ## Arguments

    * `id` - the job id.

  ## Returns

    * `{:ok, job}` - the job, with state `:executing` normalized to `:running`.
    * `{:error, :not_found}` - no such job.

  ```elixir
  {:ok, %Kathikon.Job{id: ^id}} = Kathikon.Storage.get_job(id)
  ```
  """
  @callback get_job(String.t()) :: {:ok, Job.t()} | {:error, :not_found | term()}

  @doc """
  Optional. Alias of `c:get_job/1`.

  `Kathikon.fetch/1` and `Kathikon.Batch` call it. Omitting it makes the facade
  function raise `UndefinedFunctionError`.

  ```elixir
  {:error, :not_found} = Kathikon.Storage.fetch("missing")
  ```
  """
  @callback fetch(String.t()) :: {:ok, Job.t()} | {:error, term()}

  @doc """
  Merges `changes` into a job and saves it, atomically.

  The state machine validates a change to `:state`. No history event is written.

  ## Arguments

    * `id` - the job id.
    * `changes` - a map of job fields to new values. Keys may be atoms or strings
      (strings are converted to existing atoms). Keys that are not job fields are
      ignored.

  ## Returns

    * `{:ok, job}` - the updated job.
    * `{:error, :not_found}` - no such job.
    * `{:error, {:invalid_transition, from, to}}` - `changes` moves `:state` along an
      edge the state machine does not allow.

  ```elixir
  {:ok, %Kathikon.Job{priority: 9}} = Kathikon.Storage.update_job(id, %{priority: 9})
  ```
  """
  @callback update_job(String.t(), map()) ::
              {:ok, Job.t()} | {:error, :not_found | term()}

  @doc """
  Optional. Replaces a stored job with the given struct, without state validation.

  Tests use it to age a job or force a state. The runtime does not call it.

  ## Arguments

    * `job` - the full `t:Kathikon.Job.t/0` to store. Its `id` must exist.

  ## Returns

    * `{:ok, job}` - the stored job.
    * `{:error, {:not_found, id}}` - no job with that id.

  ```elixir
  {:ok, _} = Kathikon.Storage.update(%{job | priority: 9})
  ```
  """
  @callback update(Job.t()) :: {:ok, Job.t()} | {:error, term()}

  # -- uniqueness and bulk insert callbacks ---------------------------------

  @doc """
  Optional. Inserts a job unless a conflicting job already exists.

  The conflict check and the insert are one atomic step: two concurrent calls with the
  same fingerprint produce one stored job. Backends never run user code. The
  fingerprint arrives already computed.

  ## Arguments

    * `job` - the `t:Kathikon.Job.t/0` to insert.
    * `unique` - a `t:unique/0` map.

  ## Returns

    * `{:ok, job}` - the inserted job, or, when `on_conflict: :coalesce` and a
      conflicting job exists, that existing job (its id differs from `job.id`).
    * `{:error, :unique}` - a conflict exists and `on_conflict: :error`.
    * `{:error, {:already_exists, id}}` - `job.id` is already stored.
    * `{:error, :unique_not_supported}` - the backend has no `insert_unique/2`.

  The backend must remember the fingerprint of every job it inserts this way, and must
  forget it when the job is deleted with `c:delete/1`. A finished job keeps blocking
  duplicates until it is deleted (if its state is in `:states` and the window is open).

  When a backend omits this callback, the facade returns `{:error, :unique_not_supported}`
  for a unique insert and writes nothing, so a duplicate is never inserted silently.

  ```elixir
  {:ok, first} = Kathikon.Storage.insert_unique(job_a, unique)
  {:ok, same} = Kathikon.Storage.insert_unique(job_b, unique)
  true = first.id == same.id
  ```
  """
  @callback insert_unique(Job.t(), unique()) :: {:ok, Job.t()} | {:error, term()}

  @doc """
  Optional. Inserts many jobs, one atomic unit per chunk.

  ## Arguments

    * `jobs` - a list of `t:Kathikon.Job.t/0`.
    * `opts` - options, below.

  ## Options

    * `:chunk_size` - positive integer, jobs per atomic unit. Default:
      `Kathikon.Config.insert_many_chunk_size/0` (500).
    * `:history` - `true` writes an `:inserted` history event per job (and
      `:child_created` for a job with a `batch_id`). Default `false`, which writes none.
    * `:on_error` - `:continue` (default) records a failed job in `:errors` and keeps
      going. `:abort` rolls back the current chunk and returns `{:error, reason}`.
      Chunks committed earlier stay committed.
    * `:batch_id` - the id of a `:loading` batch. The ids written in a chunk are
      attached to the batch in the same atomic unit.
    * `:unique_opts` - a list the same length as `jobs`. Element `i` is a `t:unique/0`
      map for `jobs[i]`, or `false` for no uniqueness check.

  ## Returns

    * `{:ok, result}` - an `t:insert_jobs_result/0`.
    * `{:error, {:invalid_chunk_size, value}}` - `:chunk_size` is not a positive integer.
    * `{:error, :closed}` or `{:error, :not_found}` - the `:batch_id` batch is not
      `:loading` or does not exist. The chunk is rolled back.
    * `{:error, reason}` - `on_error: :abort` met a job that could not be written
      (`{:already_exists, id}` or `:unique`).

  When a backend omits this callback, the facade inserts each job on its own: a plain job
  with `c:insert/1`, and a unique job with `c:insert_unique/2`. A unique job the backend
  cannot check gets `{index, :unique_not_supported}`, and the other jobs are still written.
  It honors `:on_error` and ignores every other option.

  ```elixir
  {:ok, %{ids: ids, errors: []}} =
    Kathikon.Storage.insert_jobs(jobs, chunk_size: 500, history: true)
  ```
  """
  @callback insert_jobs([Job.t()], keyword()) ::
              {:ok, insert_jobs_result()} | {:error, term()}

  @doc """
  Optional. Removes uniqueness index entries that can no longer block an insert:
  entries whose job is `:failed` or `:dead` and failed at or before `cutoff`, and, on a
  backend that keeps the index apart from the jobs, entries whose job is gone. The jobs
  themselves are kept. Returns the number of entries removed.

  On the Mnesia backend an entry is a row of the `:kathikon_unique` table. On the Ecto
  backend the fingerprint is a column of the job row, so the count is the number of
  `:failed` and `:dead` jobs whose fingerprint was set to `NULL`.

  `Kathikon.Pruner` calls it on every tick with the same cutoff it uses for pruning.
  Without this callback, nothing is cleared.

  ## Arguments

    * `cutoff` - a `t:DateTime.t/0`. A `:failed` or `:dead` job whose failure time is
      at or before this stops blocking inserts.

  ## Returns

  The number of entries cleared, `0` when there were none. The callback does not return
  an error tuple. A backend that cannot clear an entry should raise.

  ## Example implementation

  A backend that keeps fingerprints in a map next to the jobs:

  ```elixir
  @impl Kathikon.Storage
  def clear_unique_index(cutoff) do
    stale =
      for {fingerprint, %{state: state, failed_at: failed_at}} <- fingerprints(),
          state in [:failed, :dead],
          DateTime.compare(failed_at, cutoff) != :gt,
          do: fingerprint

    Enum.each(stale, &delete_fingerprint/1)
    length(stale)
  end
  ```
  """
  @callback clear_unique_index(DateTime.t()) :: non_neg_integer()

  # -- claim and start callbacks --------------------------------------------

  @doc """
  Optional. Claims the next due job of a queue and starts it, using a default claimant.

  A single-job convenience on top of `c:claim_available_jobs/3` and `c:start_job/3`.
  The runtime does not call it.

  ## Arguments

    * `queue` - the queue name.
    * `now` - the time that decides which jobs are due.

  ## Returns

    * `{:ok, job}` - the job, now `:running`.
    * `:not_found` - no job is due.
    * `{:error, reason}` - the claim or the start failed.

  ```elixir
  :not_found = Kathikon.Storage.claim(:default, DateTime.utc_now())
  ```
  """
  @callback claim(atom(), DateTime.t()) :: {:ok, Job.t()} | :not_found | {:error, term()}

  @doc """
  Claims one specific job for a claimant, atomically.

  The job must be `:available` or `:retryable` with `available_at` not in the future.
  It moves to `:claimed`, gets `claimed_at`, `claimant` and `node`, and a `:claimed`
  history event.

  ## Arguments

    * `job_id` - the job id.
    * `claimant` - a `t:claimant/0`.

  ## Returns

    * `{:ok, job}` - the claimed job. If the job is already `:claimed` by a claimant
      with the same `:dispatcher_id`, it is returned unchanged.
    * `{:error, :not_found}` - no such job.
    * `{:error, :already_claimed}` - claimed by a different `:dispatcher_id`.
    * `{:error, :not_claimable}` - any other state, or not yet due.

  ```elixir
  {:ok, %Kathikon.Job{state: :claimed}} = Kathikon.Storage.claim_job(job_id, claimant)
  ```
  """
  @callback claim_job(String.t(), claimant()) ::
              {:ok, Job.t()}
              | {:error, :not_found | :already_claimed | :not_claimable | term()}

  @doc """
  Claims up to `limit` due jobs from a queue, atomically.

  Selecting and claiming are one atomic step, so two callers (on any node) never receive
  the same job. A job is due when it is `:available` or `:retryable` and its
  `available_at` is not in the future. Jobs are chosen by `priority` descending, then
  `available_at` ascending. Each moves to `:claimed` with a `:claimed` history event.

  ## Arguments

    * `queue` - the queue name.
    * `limit` - a positive integer. Backends may raise `FunctionClauseError` otherwise.
    * `claimant` - a `t:claimant/0`.

  ## Returns

    * `{:ok, jobs}` - the claimed jobs, possibly `[]`.
    * `{:error, reason}` - the claim failed. Nothing is claimed.

  ```elixir
  {:ok, [%Kathikon.Job{state: :claimed}]} =
    Kathikon.Storage.claim_available_jobs(:default, 1, claimant)
  ```
  """
  @callback claim_available_jobs(atom(), pos_integer(), claimant()) ::
              {:ok, [Job.t()]} | {:error, term()}

  @doc """
  Optional. Claims and starts up to `limit` due jobs in one atomic step.

  Same selection as `c:claim_available_jobs/3`, but each job goes `:claimed` then
  `:running` before the call returns, so no caller observes a stranded `:claimed` job.
  Writes the `:claimed` and `:started` history events and sets `started_at`.
  Dispatchers use this callback to poll.

  ## Arguments

    * `queue` - the queue name.
    * `limit` - a positive integer.
    * `claimant` - a `t:claimant/0`.

  ## Returns

    * `{:ok, jobs}` - the running jobs, possibly `[]`.
    * `{:error, reason}` - nothing is claimed.

  Omitting it stops queues from running.

  ```elixir
  {:ok, [%Kathikon.Job{state: :running}]} =
    Kathikon.Storage.claim_and_start_available_jobs(:default, 10, claimant)
  ```
  """
  @callback claim_and_start_available_jobs(atom(), pos_integer(), claimant()) ::
              {:ok, [Job.t()]} | {:error, term()}

  @doc """
  Optional. Moves a `:claimed` job to `:running`.

  Sets `started_at` to `now` and writes a `:started` history event.

  ## Arguments

    * `job` - the claimed `t:Kathikon.Job.t/0`. Only its `id` is used. The stored state
      decides.
    * `claimant` - a `t:claimant/0`, stored as the event metadata.
    * `now` - the start time.

  ## Returns

    * `{:ok, job}` - the running job.
    * `{:error, :not_found}` - no such job.
    * `{:error, {:invalid_state, state}}` - the stored job is not `:claimed`.

  `Kathikon.claim/2` calls it after `c:claim_job/2`.

  ```elixir
  {:ok, %Kathikon.Job{state: :running}} =
    Kathikon.Storage.start_job(claimed, claimant, DateTime.utc_now())
  ```
  """
  @callback start_job(Job.t(), claimant(), DateTime.t()) ::
              {:ok, Job.t()} | {:error, term()}

  # -- transition callbacks --------------------------------------------------

  @doc """
  Optional. Returns a running job to `:scheduled`, to run again later.

  Dispatchers call it when a worker returns `{:sleep, seconds}`. Sets `scheduled_at` and
  `available_at` to `scheduled_at`, clears `started_at`, `claimed_at` and `claimant`,
  and writes a `:deferred` history event. The attempt count does not change.

  ## Arguments

    * `job_id` - the job id.
    * `scheduled_at` - when the job becomes due.
    * `metadata` - a `t:metadata/0` map for the event.

  ## Returns

    * `{:ok, job}` - the scheduled job.
    * `{:error, :not_found}` - no such job.
    * `{:error, {:invalid_state, state}}` - the job is not `:running`.

  ```elixir
  {:ok, %Kathikon.Job{state: :scheduled}} =
    Kathikon.Storage.defer_job(id, DateTime.add(DateTime.utc_now(), 60, :second), %{})
  ```
  """
  @callback defer_job(String.t(), DateTime.t(), metadata()) ::
              {:ok, Job.t()} | {:error, term()}

  @doc """
  Marks a job `:completed`, atomically.

  Valid from `:running` and `:waiting_for_children`. Sets `completed_at`, stores
  `result` when the job's `result_mode` is `:store` (otherwise stores `nil`), sets
  `attempts` to `metadata.attempt` when present, and writes a `:completed` event.

  ## Arguments

    * `job_id` - the job id.
    * `result` - the value the worker returned.
    * `metadata` - a `t:metadata/0` map. Reads `:attempt`.

  ## Returns

    * `{:ok, job}` - the completed job.
    * `{:error, :not_found}` - no such job.
    * `{:error, {:invalid_state, state}}` - the job is in another state.

  ```elixir
  {:ok, %Kathikon.Job{state: :completed}} =
    Kathikon.Storage.complete_job(id, %{rows: 3}, %{attempt: 1})
  ```
  """
  @callback complete_job(String.t(), term(), metadata()) ::
              {:ok, Job.t()} | {:error, term()}

  @doc """
  Records a failed attempt of a running job, atomically.

  Valid from `:running` and `:waiting_for_children`. The attempt number is
  `metadata.attempt` or, when absent, `attempts + 1`. The backend appends
  `%{at: iso8601, attempt: n, reason: string}` to `errors` and stores
  `inspect(error, pretty: true, limit: 50)` as `last_error`.

    * If the attempt number is below `max_attempts`, the job becomes `:retryable` with
      `available_at` pushed back by `Kathikon.Job.backoff_seconds/1`. One `:failed`
      event is written, with `:backoff` in its metadata.
    * Otherwise the job goes `:failed` and then `:dead` in the same atomic step. A
      `:failed` and a `:moved_to_dead` event are written.

  ## Arguments

    * `job_id` - the job id.
    * `error` - any term describing the failure.
    * `metadata` - a `t:metadata/0` map. Reads `:attempt`.

  ## Returns

    * `{:ok, job}` - the job, now `:retryable` or `:dead`.
    * `{:error, :not_found}` - no such job.
    * `{:error, {:invalid_state, state}}` - the job is in another state.

  The `:force_retry` key that dispatchers add for `{:retry, reason}` results is stored in
  the event metadata, and the built-in backends do not act on it.

  ```elixir
  {:ok, %Kathikon.Job{state: :retryable}} =
    Kathikon.Storage.fail_job(id, :timeout, %{attempt: 1})
  ```
  """
  @callback fail_job(String.t(), term(), metadata()) ::
              {:ok, Job.t()} | {:error, term()}

  @doc """
  Makes a job runnable again, now or after a delay.

  With `in: 0` (default) the job becomes `:available`. With a positive `in` it becomes
  `:scheduled` at now plus `in` seconds. `available_at` is set accordingly, `failed_at`,
  `started_at`, `claimed_at` and `claimant` are cleared, and a `:retry_scheduled` event
  is written.

  ## Arguments

    * `job_id` - the job id.
    * `opts` - options.

  ## Options

    * `:in` - seconds to wait before the job is due. Integer, default `0`.

  ## Returns

    * `{:ok, job}` - the job.
    * `{:error, :not_found}` - no such job.
    * `{:error, {:invalid_state, state}}` - the job is not `:retryable`, `:failed` or
      `:dead`.
    * `{:error, {:invalid_transition, from, to}}` - the state machine rejects the move.
      The built-in backends reject `:failed` and `:dead` jobs this way, so in practice
      only `:retryable` jobs can be retried.

  ```elixir
  {:ok, %Kathikon.Job{state: :scheduled}} = Kathikon.Storage.retry_job(id, in: 60)
  ```
  """
  @callback retry_job(String.t(), keyword()) :: {:ok, Job.t()} | {:error, term()}

  @doc """
  Marks a job `:discarded`, permanently and without retry.

  Sets `discarded_at`, `completed_at` and `last_error` (`inspect(reason)`), and writes a
  `:discarded` event whose metadata gains `:reason`. Discarding an already `:discarded`
  job returns it unchanged and writes no event.

  ## Arguments

    * `job_id` - the job id.
    * `reason` - any term.
    * `metadata` - a `t:metadata/0` map.

  ## Returns

    * `{:ok, job}` - the discarded job.
    * `{:error, :not_found}` - no such job.
    * `{:error, {:invalid_transition, from, :discarded}}` - the state machine rejects the
      move. The built-in backends accept `:running` and `:failed` only.
    * `{:error, {:invalid_state, state}}` - the job is in a state not meant to be
      discarded.

  ```elixir
  {:ok, %Kathikon.Job{state: :discarded}} =
    Kathikon.Storage.discard_job(id, :bad_input, %{})
  ```
  """
  @callback discard_job(String.t(), term(), metadata()) ::
              {:ok, Job.t()} | {:error, term()}

  @doc """
  Cancels a job that has not started.

  Valid from `:scheduled`, `:available` and `:claimed`. Sets `cancelled_at` and writes a
  `:cancelled` event whose metadata gains `:reason`.

  ## Arguments

    * `job_id` - the job id.
    * `reason` - any term.
    * `metadata` - a `t:metadata/0` map.

  ## Returns

    * `{:ok, job}` - the cancelled job.
    * `{:error, :not_found}` - no such job.
    * `{:error, :running}` - the job is running. A running job cannot be cancelled.
    * `{:error, {:invalid_state, state}}` - the job is already `:completed`, `:cancelled`,
      `:discarded` or `:dead`.
    * `{:error, {:invalid_transition, from, :cancelled}}` - any other state.

  ```elixir
  {:ok, %Kathikon.Job{state: :cancelled}} =
    Kathikon.Storage.cancel_job(id, :user_request, %{})
  ```
  """
  @callback cancel_job(String.t(), term(), metadata()) ::
              {:ok, Job.t()} | {:error, term()}

  @doc """
  Moves a job straight to `:dead`, the dead-letter state.

  Valid from `:failed` and `:running`. Sets `last_error` (`inspect(reason)`) and
  `failed_at`, and writes a `:moved_to_dead` event whose metadata gains `:reason`.

  ## Arguments

    * `job_id` - the job id.
    * `reason` - any term.
    * `metadata` - a `t:metadata/0` map.

  ## Returns

    * `{:ok, job}` - the dead job.
    * `{:error, :not_found}` - no such job.
    * `{:error, {:invalid_state, state}}` - the job is in another state.
    * `{:error, {:invalid_transition, from, to}}` - the built-in backends accept
      `:retryable` in their state check, but the state machine then rejects it.

  ```elixir
  {:ok, %Kathikon.Job{state: :dead}} =
    Kathikon.Storage.move_to_dead_letter(id, :manual, %{})
  ```
  """
  @callback move_to_dead_letter(String.t(), term(), metadata()) ::
              {:ok, Job.t()} | {:error, term()}

  # -- query callbacks -------------------------------------------------------

  @doc """
  Lists jobs, optionally filtered.

  ## Arguments

    * `opts` - options.

  ## Options

    * `:queue` - only jobs of this queue (atom).
    * `:state` - only jobs in this state (atom).

  ## Returns

    * `{:ok, jobs}` - the matching jobs. The order is not specified. Do not rely on it.
    * `{:error, reason}` - the query failed.

  ```elixir
  {:ok, jobs} = Kathikon.Storage.list_jobs(queue: :default, state: :running)
  ```
  """
  @callback list_jobs(keyword()) :: {:ok, [Job.t()]} | {:error, term()}

  @doc """
  Optional. Lists one page of jobs with a total count.

  ## Arguments

    * `opts` - options.

  ## Options

    * `:queue` - only jobs of this queue (atom). Default: all queues.
    * `:states` - only jobs in these states (list of atoms). Default: all states.
    * `:limit` - page size, default `50`.
    * `:offset` - jobs to skip, default `0`.
    * `:order` - `:newest` (default) or `:oldest`, by `inserted_at`.

  ## Returns

    * `{:ok, %{jobs: jobs, total: n}}` - one page, and the number of jobs that match
      the filters before paging.
    * `{:error, reason}` - the query failed.

  When a backend omits this callback, the facade filters, sorts and pages the result of
  `c:list_jobs/1` in memory.

  ```elixir
  {:ok, %{jobs: jobs, total: total}} =
    Kathikon.Storage.list_jobs_page(states: [:failed], limit: 20, offset: 40)
  ```
  """
  @callback list_jobs_page(keyword()) ::
              {:ok, %{jobs: [Job.t()], total: non_neg_integer()}} | {:error, term()}

  @doc """
  Lists dead-letter jobs (state `:dead`).

  ## Arguments

    * `opts` - options as for `c:list_jobs/1` (`:queue`). The `:state` option is
      forced to `:dead`.

  ## Returns

    * `{:ok, jobs}` - the dead jobs, in unspecified order.
    * `{:error, reason}` - the query failed.

  ```elixir
  {:ok, dead} = Kathikon.Storage.list_dead_jobs(queue: :default)
  ```
  """
  @callback list_dead_jobs(keyword()) :: {:ok, [Job.t()]} | {:error, term()}

  @doc """
  Optional. Returns every job. Intended for tests and small tools.

  Returns a list of `t:Kathikon.Job.t/0`, in unspecified order.

  ```elixir
  jobs = Kathikon.Storage.all()
  ```
  """
  @callback all() :: [Job.t()]

  # -- history callbacks -----------------------------------------------------

  @doc """
  Stores a history event.

  The backend writes lifecycle events itself, inside each transition. This callback
  adds events from outside the backend: batch completion, rerun requests, custom events.

  ## Arguments

    * `job_id` - the job id. The built-in backends read the id from `event.job_id`, so
      pass the same value in both. They do not check that the job exists.
    * `event` - a `t:history_event/0`.

  ## Returns

    * `:ok`
    * `{:error, reason}` - the write failed.

  ```elixir
  :ok =
    Kathikon.Storage.insert_history_event(job_id, %{
      id: "e1",
      job_id: job_id,
      event: :rerun_requested,
      from_state: :completed,
      to_state: :available,
      metadata: %{},
      inserted_at: DateTime.utc_now()
    })
  ```
  """
  @callback insert_history_event(String.t(), history_event()) :: :ok | {:error, term()}

  @doc """
  Lists the history of a job, oldest event first.

  The order of events with equal `inserted_at` is unspecified. `Kathikon.Storage.Ecto`
  returns them in write order.

  ## Arguments

    * `job_id` - the job id.

  ## Returns

    * `{:ok, events}` - a list of `t:history_event/0`. `[]` when the job has no events
      or does not exist.
    * `{:error, reason}` - the query failed.

  ```elixir
  {:ok, [%{event: :inserted} | _]} = Kathikon.Storage.list_history(job_id)
  ```
  """
  @callback list_history(String.t()) :: {:ok, [history_event()]} | {:error, term()}

  # -- scheduling and pruning callbacks ---------------------------------------

  @doc """
  Optional. Moves due scheduled jobs to `:available`.

  Every `:scheduled` job whose `scheduled_at` is not after `now` becomes `:available`
  with `available_at` set to `now`, and gets a `:scheduled` history event. The promoter
  calls this on a timer. A backend may cap the number of jobs it promotes per call.

  ## Arguments

    * `now` - the reference time.

  ## Returns

  The number of jobs promoted, `0` when none are due or the operation could not run.

  ```elixir
  promoted = Kathikon.Storage.promote_scheduled(DateTime.utc_now())
  ```
  """
  @callback promote_scheduled(DateTime.t()) :: non_neg_integer()

  @doc """
  Optional. Lists finished jobs old enough to delete.

  A job is prunable when its state is `:completed`, `:cancelled` or `:discarded` and its
  finish time (`completed_at`, else `discarded_at`, else `cancelled_at`, else
  `inserted_at`) is not after `cutoff`. Jobs in `:failed` and `:dead` are never
  prunable. The pruner deletes each result with `c:delete/1`.

  ## Arguments

    * `cutoff` - jobs finished at or before this time are returned.

  ## Returns

  A list of `t:Kathikon.Job.t/0`.

  ```elixir
  jobs = Kathikon.Storage.prunable_jobs(DateTime.add(DateTime.utc_now(), -7, :day))
  ```
  """
  @callback prunable_jobs(DateTime.t()) :: [Job.t()]

  @typedoc """
  A job that `c:prune/2` deleted: its `:id`, `:queue` and `:state`.
  """
  @type pruned_job :: %{id: String.t(), queue: atom() | String.t(), state: Job.state()}

  @doc """
  Optional. Deletes up to `limit` prunable jobs in one transaction.

  Prunable means the same as in `c:prunable_jobs/1`. The oldest finished jobs go
  first. Each job is deleted with its history events and its uniqueness record, as
  with `c:delete/1`. A backend that several nodes share should skip rows another
  pruner holds (`FOR UPDATE SKIP LOCKED`), so pruners on different nodes do not wait
  for or deadlock on each other. The pruner calls it repeatedly until a batch comes
  back smaller than `limit`. Without it, `Kathikon.Storage.prune/2` uses
  `c:prunable_jobs/1` and `c:delete/1`.

  ## Arguments

    * `cutoff` - jobs finished at or before this time are deleted.
    * `limit` - the most jobs to delete, a positive integer.

  ## Returns

  `{count, pruned}`, where `pruned` lists each deleted job as a `t:pruned_job/0`, read
  from the stored columns so that the payload need not be decoded.

  ```elixir
  {count, _pruned} = Kathikon.Storage.prune(DateTime.add(DateTime.utc_now(), -7, :day), 500)
  ```
  """
  @callback prune(DateTime.t(), pos_integer()) :: {non_neg_integer(), [pruned_job()]}

  @doc """
  Optional. Permanently removes a job, its history events and its uniqueness record.

  Deleting a job frees its uniqueness fingerprint.

  ## Arguments

    * `id` - the job id.

  ## Returns

  * `:ok` - the job is removed, also when no such job exists.
  * `{:error, reason}` - the backend could not delete the job. The built-in backends
    always return `:ok`.

  ```elixir
  :ok = Kathikon.Storage.delete(id)
  ```
  """
  @callback delete(String.t()) :: :ok | {:error, term()}

  # -- batch callbacks -------------------------------------------------------

  @doc """
  Optional. Stores a batch record, replacing any record with the same `:batch_id`.

  ## Arguments

    * `batch` - a `t:batch_attrs/0`. Only `:batch_id` is required by the backend.

  ## Returns

    * `{:ok, batch}` - the stored map.
    * `{:error, reason}` - the write failed, or `:batch_id` is missing.

  ```elixir
  {:ok, _} = Kathikon.Storage.write_batch(%{batch | status: :completed})
  ```
  """
  @callback write_batch(batch_attrs()) :: {:ok, batch_attrs()} | {:error, term()}

  @doc """
  Optional. Reads one batch record.

  ## Arguments

    * `batch_id` - the batch id.

  ## Returns

    * `{:ok, batch}` - a `t:batch/0`.
    * `{:error, :not_found}` - no such batch.

  ```elixir
  {:ok, %{status: :running}} = Kathikon.Storage.fetch_batch(batch_id)
  ```
  """
  @callback fetch_batch(String.t()) :: {:ok, batch()} | {:error, :not_found | term()}

  @doc """
  Optional. Lists every batch record.

  Returns a list of `t:batch/0`, in unspecified order.

  ```elixir
  batches = Kathikon.Storage.list_batches()
  ```
  """
  @callback list_batches() :: [batch()]

  @doc """
  Optional. Opens a streaming batch for a running parent job.

  Writes a `:loading` batch record. The parent stays `:running`. Children are added
  with `c:insert_jobs/2` (option `:batch_id`) or `c:record_batch_appended/2`, and the
  batch is sealed with `c:close_batch/1`.

  ## Arguments

    * `parent_job_id` - the id of the parent job, which must be `:running`.
    * `batch_attrs` - a `t:batch_attrs/0`. The backend adds these defaults
      under it: `parent_job_id`, `child_job_ids: []`, `pending_count: 0`,
      `expected_count: 0` and `status: :loading`. Keys in `batch_attrs` win.

  ## Returns

    * `{:ok, batch}` - the stored `t:batch/0`.
    * `{:error, :not_found}` - no such parent.
    * `{:error, {:invalid_state, state}}` - the parent is not `:running`.

  ```elixir
  {:ok, %{status: :loading}} =
    Kathikon.Storage.open_batch(parent_id, %{batch_id: "b1", status: :loading})
  ```
  """
  @callback open_batch(String.t(), batch_attrs()) :: {:ok, batch()} | {:error, term()}

  @doc """
  Optional. Seals a `:loading` batch and starts waiting for its children.

  In one atomic step the parent moves from `:running` to `:waiting_for_children` (with a
  `:batch_started` event and `batch_id` set), and the batch becomes `:running`.

  ## Arguments

    * `batch_id` - the batch id.

  ## Returns

    * `{:ok, :pending, batch}` - children are still pending.
    * `{:ok, :complete, batch, parent}` - all children already finished and the success
      policy is met.
    * `{:ok, :fail, batch, parent}` - all children already finished and the policy is
      not met.
    * `{:error, :not_found}` - no such batch (or parent).
    * `{:error, :closed}` - the batch is not `:loading`.
    * `{:error, {:invalid_state, state}}` - the parent is not `:running`.

  ```elixir
  {:ok, :pending, %{status: :running}} = Kathikon.Storage.close_batch(batch_id)
  ```
  """
  @callback close_batch(String.t()) :: batch_intent()

  @doc """
  Optional. Opens and seals a batch in one atomic step, inserting the children.

  In one atomic step: the parent moves from `:running` to `:waiting_for_children` (a
  `:child_created` and a `:batch_started` event), every child is inserted (with
  `:inserted` and `:child_created` events), and the batch record is written with
  `child_job_ids` and `pending_count` set to the number of children.

  ## Arguments

    * `parent_job_id` - the parent job id. The parent must be `:running`.
    * `child_jobs` - a list of `t:Kathikon.Job.t/0`. Build them with `batch_id` and
      `parent_job_id` set.
    * `batch_attrs` - a `t:batch_attrs/0`. The map is stored with the child ids and
      counts added.

  ## Returns

    * `{:ok, batch}` - the stored `t:batch/0`.
    * `{:error, :not_found}` - no such parent.
    * `{:error, {:invalid_state, state}}` - the parent is not `:running`.
    * `{:error, {:already_exists, id}}` - a child id is already stored. Nothing is written.

  `Kathikon.Batch` uses `c:open_batch/2`, `c:insert_jobs/2` and `c:close_batch/1`
  instead.

  ```elixir
  {:ok, %{pending_count: 2}} =
    Kathikon.Storage.start_batch(parent_id, [child_a, child_b], %{batch_id: "b1"})
  ```
  """
  @callback start_batch(String.t(), [Job.t()], batch_attrs()) ::
              {:ok, batch()} | {:error, term()}

  @doc """
  Optional. Attaches already-inserted jobs to a `:loading` batch.

  Adds `ids` to `child_job_ids`, and the count of `ids` to `pending_count` and
  `expected_count`. `Kathikon.Batch` calls it after the facade's fallback
  `c:insert_jobs/2` (which ignores `:batch_id`). A backend that implements
  `c:insert_jobs/2` fully does not need it called.

  ## Arguments

    * `batch_id` - the batch id.
    * `ids` - the job ids to attach.

  ## Returns

    * `{:ok, batch}` - the updated batch.
    * `{:error, :not_found}` - no such batch.
    * `{:error, :closed}` - the batch is not `:loading`.

  ```elixir
  {:ok, %{expected_count: 2}} = Kathikon.Storage.record_batch_appended(batch_id, ids)
  ```
  """
  @callback record_batch_appended(String.t(), [String.t()]) ::
              {:ok, batch()} | {:error, term()}

  @doc """
  Optional. Counts a finished child against its batch and reports what to do next.

  The caller passes a child that just reached a final state. The counter update is
  atomic. Counters change by the child's state: `:completed` adds a success,
  `:failed`, `:dead` and `:discarded` add a failure, `:cancelled` adds a cancellation.
  Any other state leaves the batch unchanged. `pending_count` drops by one for the first
  three kinds.

  ## Arguments

    * `child` - the finished `t:Kathikon.Job.t/0`. Its `batch_id` selects the batch.

  ## Returns

  A `t:batch_intent/0`:

    * `{:ok, :ignored}` - the child has no `batch_id`.
    * `{:ok, :already_finished}` - the batch has no pending children, or is not
      `:loading` or `:running`.
    * `{:ok, :pending, batch}`, `{:ok, :complete, batch, parent}` or
      `{:ok, :fail, batch, parent}` - as described in `t:batch_intent/0`.
    * `{:error, :not_found}` - the batch or its parent does not exist.

  ```elixir
  {:ok, :complete, batch, parent} = Kathikon.Storage.record_batch_child_finished(child)
  ```
  """
  @callback record_batch_child_finished(Job.t()) :: batch_intent()

  # -- schedule callbacks ----------------------------------------------------

  @doc """
  Optional. Stores a recurring schedule, replacing any schedule with the same `:id`.

  ## Arguments

    * `schedule` - a `t:schedule/0`. `:id` is required.

  ## Returns

    * `{:ok, schedule}` - the stored schedule.
    * `{:error, reason}` - the write failed, or `:id` is missing.

  ```elixir
  {:ok, _} = Kathikon.Storage.write_schedule(%{id: "nightly", cron: "0 3 * * *"})
  ```
  """
  @callback write_schedule(schedule()) :: {:ok, schedule()} | {:error, term()}

  @doc """
  Optional. Reads one schedule.

  ## Arguments

    * `id` - the schedule id.

  ## Returns

    * `{:ok, schedule}` - a `t:schedule/0`.
    * `{:error, :not_found}` - no such schedule.

  ```elixir
  {:ok, %{cron: "0 3 * * *"}} = Kathikon.Storage.fetch_schedule("nightly")
  ```
  """
  @callback fetch_schedule(String.t()) :: {:ok, schedule()} | {:error, :not_found | term()}

  @doc """
  Optional. Removes a schedule.

  ## Arguments

    * `id` - the schedule id.

  ## Returns

  `:ok`, also when no such schedule exists.

  ```elixir
  :ok = Kathikon.Storage.delete_schedule("nightly")
  ```
  """
  @callback delete_schedule(String.t()) :: :ok

  @doc """
  Optional. Lists every schedule.

  Returns a list of `t:schedule/0`, in unspecified order.

  ```elixir
  schedules = Kathikon.Storage.list_schedules()
  ```
  """
  @callback list_schedules() :: [schedule()]

  @typedoc """
  The function `c:lock_schedule/2` calls with the locked schedule. It returns one of:

    * `{:write, schedule, result}` - store `schedule` (same id) and commit.
    * `{:ok, result}` - commit without changing the schedule.
    * `{:error, reason}` - roll back everything the function wrote.
  """
  @type schedule_fun ::
          (schedule() -> {:write, schedule(), term()} | {:ok, term()} | {:error, term()})

  @doc """
  Optional. Runs a function on a schedule while holding a write lock on it.

  In one transaction, the backend reads the schedule with a lock that keeps any
  other `lock_schedule/2` on the same id waiting, calls `fun` with it, and then
  stores, commits or rolls back as `fun` returns (see `t:schedule_fun/0`). Writes
  that `fun` makes through `Kathikon` itself, such as inserting a job, join the
  transaction, so they commit or roll back with it. An exception raised in `fun`
  rolls back the transaction and is re-raised.

  `Kathikon.Scheduler.BuiltIn` uses it so that a cron run fires once even when
  several nodes tick at the same moment: the second node waits for the lock, then
  sees the `last_fired_at` the first one wrote. Without the callback,
  `Kathikon.Storage.lock_schedule/2` reads, calls and writes without a lock, which
  is safe only on one node.

  ## Arguments

    * `id` - the schedule id.
    * `fun` - a `t:schedule_fun/0`.

  ## Returns

    * `{:ok, result}` - `fun` returned `{:write, _, result}` or `{:ok, result}`, and
      the transaction committed.
    * `{:error, :not_found}` - no such schedule. `fun` was not called.
    * `{:error, reason}` - `fun` returned `{:error, reason}`, or the transaction
      failed.

  ```elixir
  {:ok, :done} =
    Kathikon.Storage.lock_schedule("nightly", fn schedule ->
      {:write, %{schedule | cron: "0 4 * * *"}, :done}
    end)
  ```
  """
  @callback lock_schedule(String.t(), schedule_fun()) :: {:ok, term()} | {:error, term()}

  @optional_callbacks [
    clear_unique_index: 1,
    write_batch: 1,
    fetch_batch: 1,
    list_batches: 0,
    open_batch: 2,
    close_batch: 1,
    start_batch: 3,
    record_batch_appended: 2,
    record_batch_child_finished: 1,
    write_schedule: 1,
    fetch_schedule: 1,
    delete_schedule: 1,
    list_schedules: 0,
    lock_schedule: 2,
    start_job: 3,
    claim_and_start_available_jobs: 3,
    defer_job: 3,
    insert: 1,
    insert_unique: 2,
    update: 1,
    fetch: 1,
    claim: 2,
    promote_scheduled: 1,
    prunable_jobs: 1,
    prune: 2,
    delete: 1,
    all: 0,
    list_jobs_page: 1,
    insert_jobs: 2
  ]

  # -- facade: setup and backend selection -------------------------------------

  @doc """
  Prepares the configured backend so the other functions work. Calls `c:setup/0`.

  The application calls it at start. Call it yourself when you embed Kathikon in a
  script, a Livebook or a test without starting the application.

  Returns `:ok`. Raises when the backend cannot be prepared.

  ## Examples

      iex> Kathikon.Storage.setup()
      :ok
  """
  @spec setup() :: :ok
  def setup, do: backend_module().setup()

  @doc """
  Deletes every job, history event, batch and schedule. Calls `c:clear_jobs!/0`.

  The schema stays. Use it between tests. Returns `:ok`.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, _id} = Kathikon.Storage.insert_job(job)
      iex> Kathikon.Storage.clear_jobs!()
      :ok
      iex> Kathikon.Storage.all()
      []
  """
  @spec clear_jobs!() :: :ok
  def clear_jobs!, do: backend_module().clear_jobs!()

  @doc """
  Returns the backend to a clean, ready state. Calls `c:reset!/0`.

  On `Kathikon.Storage.Mnesia` this drops and recreates the tables. On
  `Kathikon.Storage.Ecto` it only empties them. Returns `:ok`.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, _id} = Kathikon.Storage.insert_job(job)
      iex> Kathikon.Storage.reset!()
      :ok
      iex> Kathikon.Storage.all()
      []
  """
  @spec reset!() :: :ok
  def reset!, do: backend_module().reset!()

  @doc """
  Returns the backend module in effect for the calling process.

  A per-process override (see `set_test_backend!/1` and `with_backend/2`) wins over
  `config :kathikon, storage_backend: module`. The default is
  `Kathikon.Storage.Mnesia`.

  ## Examples

      iex> Kathikon.Storage.backend()
      Kathikon.Storage.Mnesia
  """
  @spec backend() :: module()
  def backend, do: backend_module()

  @doc """
  Sets the backend module for the whole node, at runtime.

  Writes the `:storage_backend` application setting. Data does not move between
  backends. Call it before the application starts using storage, or in tests. Returns
  `:ok`.

  ## Arguments

    * `module` - a module that implements `Kathikon.Storage`.

  ## Examples

      iex> previous = Kathikon.Storage.backend()
      iex> Kathikon.Storage.backend(Kathikon.Storage.Mnesia)
      :ok
      iex> Kathikon.Storage.backend()
      Kathikon.Storage.Mnesia
      iex> Kathikon.Storage.backend(previous)
      :ok
  """
  @spec backend(module()) :: :ok
  def backend(module) when is_atom(module) do
    Application.put_env(:kathikon, @backend_key, module)
  end

  @doc """
  Overrides the backend for the calling process only.

  Other processes keep using the configured backend. This suits tests that substitute a
  mock or a second backend: set it in `setup`, and call `clear_test_backend!/0` in
  `on_exit` (a process that ends discards its own override). Processes that the test
  spawns do not inherit the override. Returns `:ok`.

  ## Arguments

    * `module` - a module that implements `Kathikon.Storage`.

  ## Examples

      iex> Kathikon.Storage.set_test_backend!(Kathikon.Storage.Ecto)
      :ok
      iex> Kathikon.Storage.backend()
      Kathikon.Storage.Ecto
      iex> Kathikon.Storage.clear_test_backend!()
      :ok
      iex> Kathikon.Storage.backend()
      Kathikon.Storage.Mnesia
  """
  @spec set_test_backend!(module()) :: :ok
  def set_test_backend!(module) when is_atom(module) do
    Process.put(@storage_override, module)
    :ok
  end

  @doc """
  Removes the per-process backend override set by `set_test_backend!/1`.

  Returns `:ok`, also when no override is set.

  ## Examples

      iex> Kathikon.Storage.clear_test_backend!()
      :ok
  """
  @spec clear_test_backend!() :: :ok
  def clear_test_backend! do
    Process.delete(@storage_override)
    :ok
  end

  @doc """
  Runs `fun` with `module` as the backend of the calling process, then restores the
  previous override.

  The previous state is restored even when `fun` raises.

  ## Arguments

    * `module` - a module that implements `Kathikon.Storage`.
    * `fun` - a zero-arity function.

  Returns the value of `fun`.

  ## Examples

      iex> Kathikon.Storage.with_backend(Kathikon.Storage.Ecto, fn -> Kathikon.Storage.backend() end)
      Kathikon.Storage.Ecto
      iex> Kathikon.Storage.backend()
      Kathikon.Storage.Mnesia
  """
  @spec with_backend(module(), (-> result)) :: result when result: var
  def with_backend(module, fun) when is_atom(module) and is_function(fun, 0) do
    previous = Process.get(@storage_override)
    Process.put(@storage_override, module)

    try do
      fun.()
    after
      case previous do
        nil -> Process.delete(@storage_override)
        mod -> Process.put(@storage_override, mod)
      end
    end
  end

  # -- facade: inserting ---------------------------------------------------------

  @doc """
  Inserts a job. Calls `c:insert/1`.

  ## Arguments

    * `job` - a `t:Kathikon.Job.t/0`.

  ## Returns

    * `{:ok, job}` - the stored job.
    * `{:error, {:already_exists, id}}` - a job with that id exists.

  Raises `UndefinedFunctionError` when the backend omits `c:insert/1`.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{"to" => "a@b.com"}, [])
      iex> {:ok, stored} = Kathikon.Storage.insert(job)
      iex> stored.state
      :available
      iex> Kathikon.Storage.insert(job)
      {:error, {:already_exists, job.id}}
  """
  @spec insert(Job.t()) :: {:ok, Job.t()} | {:error, term()}
  def insert(job), do: backend_module().insert(job)

  @doc """
  Inserts a job and returns its id. Calls `c:insert_job/1`.

  ## Arguments

    * `job` - a `t:job/0`.

  ## Returns

    * `{:ok, id}` - the id of the stored job.
    * `{:error, {:already_exists, id}}` - a job with that id exists.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{"to" => "a@b.com"}, [])
      iex> {:ok, id} = Kathikon.Storage.insert_job(job)
      iex> id == job.id
      true
      iex> Kathikon.Storage.insert_job(job)
      {:error, {:already_exists, job.id}}
  """
  @spec insert_job(job()) :: {:ok, String.t()} | {:error, term()}
  def insert_job(job), do: backend_module().insert_job(job)

  @doc """
  Inserts a job with or without a uniqueness check. This is the entry point of
  `Kathikon.insert/3` and of the built-in scheduler.

  ## Arguments

    * `job` - a `t:Kathikon.Job.t/0`.
    * `unique` - `false` calls `insert/1`. A `t:unique/0` map calls `insert_unique/2`.

  ## Returns

  As `insert/1` or `insert_unique/2`.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, stored} = Kathikon.Storage.insert_prepared(job, false)
      iex> stored.id == job.id
      true

      iex> unique = %{fingerprint: "welcome-1", period: 60, timestamp: :inserted_at, states: [:available], on_conflict: :coalesce}
      iex> first = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> second = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, a} = Kathikon.Storage.insert_prepared(first, unique)
      iex> {:ok, b} = Kathikon.Storage.insert_prepared(second, unique)
      iex> a.id == b.id
      true
  """
  @spec insert_prepared(Job.t(), false | unique()) :: {:ok, Job.t()} | {:error, term()}
  def insert_prepared(job, false), do: insert(job)
  def insert_prepared(job, unique) when is_map(unique), do: insert_unique(job, unique)

  @doc """
  Inserts a job unless a conflicting job exists. Calls `c:insert_unique/2`.

  When the backend omits the callback, falls back to `insert/1` and does not enforce
  uniqueness.

  ## Arguments

    * `job` - a `t:Kathikon.Job.t/0`.
    * `unique` - a `t:unique/0` map. The fingerprint must already be computed.

  ## Returns

    * `{:ok, job}` - the inserted job, or the existing job when `on_conflict: :coalesce`.
    * `{:error, :unique}` - a conflict exists and `on_conflict: :error`.
    * `{:error, {:already_exists, id}}` - `job.id` is already stored.

  ## Examples

      iex> unique = %{fingerprint: "report-7", period: 60, timestamp: :inserted_at, states: [:available], on_conflict: :error}
      iex> first = Kathikon.Job.build(MyApp.ReportWorker, %{}, [])
      iex> {:ok, _stored} = Kathikon.Storage.insert_unique(first, unique)
      iex> second = Kathikon.Job.build(MyApp.ReportWorker, %{}, [])
      iex> Kathikon.Storage.insert_unique(second, unique)
      {:error, :unique}
  """
  @spec insert_unique(Job.t(), unique()) :: {:ok, Job.t()} | {:error, term()}
  def insert_unique(job, unique) when is_map(unique) do
    if exports?(:insert_unique, 2),
      do: backend_module().insert_unique(job, unique),
      else: {:error, :unique_not_supported}
  end

  @doc """
  Clears uniqueness index rows that no longer block anything. Calls
  `c:clear_unique_index/1`.

  Clears the entries of `:failed` and `:dead` jobs that failed at or before `cutoff`, so
  they stop blocking inserts. The jobs are kept. Returns `0` when the backend does not
  implement the callback.

  ## Arguments

    * `cutoff` - a `t:DateTime.t/0`. Failed and dead jobs that failed at or before it no
      longer block inserts.

  ## Returns

  The number of entries cleared, as a non-negative integer. It does not return an error
  tuple.

  ## Examples

  Nothing to clear:

      iex> cutoff = DateTime.add(DateTime.utc_now(), -3600, :second)
      iex> Kathikon.Storage.clear_unique_index(cutoff)
      0
  """
  @spec clear_unique_index(DateTime.t()) :: non_neg_integer()
  def clear_unique_index(cutoff) do
    if exports?(:clear_unique_index, 1),
      do: backend_module().clear_unique_index(cutoff),
      else: 0
  end

  @doc false
  @spec exports?(atom(), arity()) :: boolean()
  def exports?(function, arity) do
    mod = backend_module()
    match?({:module, _}, Code.ensure_loaded(mod)) and function_exported?(mod, function, arity)
  end

  @doc """
  Inserts many jobs. Calls `c:insert_jobs/2`.

  When the backend omits the callback, inserts each job on its own with `insert/1`. The
  fallback honors `:on_error` and ignores the other options.

  ## Arguments

    * `jobs` - a list of `t:Kathikon.Job.t/0`.
    * `opts` - options.

  ## Options

    * `:chunk_size` - positive integer, jobs per atomic unit. Default
      `Kathikon.Config.insert_many_chunk_size/0`.
    * `:history` - `true` writes an `:inserted` event per job. Default `false`.
    * `:on_error` - `:continue` (default) or `:abort`.
    * `:batch_id` - id of a `:loading` batch to attach the written ids to.
    * `:unique_opts` - a list, one `t:unique/0` map or `false` per job.

  ## Returns

    * `{:ok, result}` - a `t:insert_jobs_result/0`.
    * `{:error, {:invalid_chunk_size, value}}` - `:chunk_size` is not a positive integer.
    * `{:error, reason}` - `on_error: :abort` met an error, or the `:batch_id` batch is
      closed or missing.

  ## Examples

      iex> jobs = for n <- 1..3, do: Kathikon.Job.build(MyApp.ImportWorker, %{"n" => n}, [])
      iex> {:ok, %{ids: ids, errors: []}} = Kathikon.Storage.insert_jobs(jobs, chunk_size: 2)
      iex> ids == Enum.map(jobs, & &1.id)
      true
      iex> Kathikon.Storage.insert_jobs(jobs, on_error: :abort)
      {:error, {:already_exists, hd(jobs).id}}
      iex> Kathikon.Storage.insert_jobs(jobs, chunk_size: 0)
      {:error, {:invalid_chunk_size, 0}}
  """
  @spec insert_jobs([Job.t()], keyword()) :: {:ok, insert_jobs_result()} | {:error, term()}
  def insert_jobs(jobs, opts \\ []) when is_list(jobs) and is_list(opts) do
    if exports?(:insert_jobs, 2),
      do: backend_module().insert_jobs(jobs, opts),
      else: insert_jobs_fallback(jobs, opts)
  end

  # -- facade: reading and updating -----------------------------------------------

  @doc """
  Replaces a stored job with the given struct, without state validation. Calls
  `c:update/1`.

  ## Arguments

    * `job` - the full `t:Kathikon.Job.t/0` to store.

  ## Returns

    * `{:ok, job}` - the stored job.
    * `{:error, {:not_found, id}}` - no job with that id.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, stored} = Kathikon.Storage.insert(job)
      iex> {:ok, updated} = Kathikon.Storage.update(%{stored | priority: 5})
      iex> updated.priority
      5
      iex> Kathikon.Storage.update(%{stored | id: "missing"})
      {:error, {:not_found, "missing"}}
  """
  @spec update(Job.t()) :: {:ok, Job.t()} | {:error, term()}
  def update(job), do: backend_module().update(job)

  @doc """
  Merges changes into a stored job. Calls `c:update_job/2`.

  A change to `:state` is validated by the state machine. No history event is written.

  ## Arguments

    * `id` - the job id.
    * `changes` - a map of job fields to new values.

  ## Returns

    * `{:ok, job}` - the updated job.
    * `{:error, :not_found}` - no such job.
    * `{:error, {:invalid_transition, from, to}}` - the state change is not allowed.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, id} = Kathikon.Storage.insert_job(job)
      iex> {:ok, updated} = Kathikon.Storage.update_job(id, %{priority: 3})
      iex> updated.priority
      3
      iex> Kathikon.Storage.update_job(id, %{state: :completed})
      {:error, {:invalid_transition, :available, :completed}}
      iex> Kathikon.Storage.update_job("missing", %{priority: 1})
      {:error, :not_found}
  """
  @spec update_job(String.t(), map()) :: {:ok, Job.t()} | {:error, term()}
  def update_job(id, changes), do: backend_module().update_job(id, changes)

  @doc """
  Reads a job. Calls `c:fetch/1`.

  Raises `UndefinedFunctionError` when the backend omits the callback. Use
  `get_job/1` for the required equivalent.

  ## Arguments

    * `id` - the job id.

  ## Returns

    * `{:ok, job}` - the job.
    * `{:error, :not_found}` - no such job.
    * `{:error, :undecodable}` - `Kathikon.Storage.Ecto` only: the stored job names an
      atom this node does not have, for example a worker module from another release.
      See "Jobs this node cannot read" in `Kathikon.Storage.Ecto`.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, _stored} = Kathikon.Storage.insert(job)
      iex> {:ok, fetched} = Kathikon.Storage.fetch(job.id)
      iex> fetched.worker
      MyApp.EmailWorker
      iex> Kathikon.Storage.fetch("missing")
      {:error, :not_found}
  """
  @spec fetch(String.t()) :: {:ok, Job.t()} | {:error, term()}
  def fetch(id), do: backend_module().fetch(id)

  @doc """
  Reads a job. Calls `c:get_job/1`.

  ## Arguments

    * `id` - the job id.

  ## Returns

    * `{:ok, job}` - the job.
    * `{:error, :not_found}` - no such job.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{"to" => "a@b.com"}, [])
      iex> {:ok, id} = Kathikon.Storage.insert_job(job)
      iex> {:ok, fetched} = Kathikon.Storage.get_job(id)
      iex> fetched.args
      %{"to" => "a@b.com"}
      iex> Kathikon.Storage.get_job("missing")
      {:error, :not_found}
  """
  @spec get_job(String.t()) :: {:ok, Job.t()} | {:error, term()}
  def get_job(id), do: backend_module().get_job(id)

  @doc """
  Returns every stored job. Calls `c:all/0`.

  The order is unspecified. Intended for tests and small tools, because it loads every
  job.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, _stored} = Kathikon.Storage.insert(job)
      iex> Enum.map(Kathikon.Storage.all(), & &1.id) == [job.id]
      true
  """
  @spec all() :: [Job.t()]
  def all, do: backend_module().all()

  @doc """
  Lists jobs, optionally filtered by queue and state. Calls `c:list_jobs/1`.

  ## Arguments

    * `opts` - options.

  ## Options

    * `:queue` - only jobs of this queue (atom).
    * `:state` - only jobs in this state (atom).

  ## Returns

    * `{:ok, jobs}` - the matching jobs, in unspecified order.
    * `{:error, reason}` - the query failed.

  ## Examples

      iex> default = Kathikon.Job.build(MyApp.EmailWorker, %{}, queue: :default)
      iex> other = Kathikon.Job.build(MyApp.EmailWorker, %{}, queue: :priority)
      iex> {:ok, _} = Kathikon.Storage.insert(default)
      iex> {:ok, _} = Kathikon.Storage.insert(other)
      iex> {:ok, jobs} = Kathikon.Storage.list_jobs(queue: :priority)
      iex> Enum.map(jobs, & &1.id) == [other.id]
      true
      iex> {:ok, all} = Kathikon.Storage.list_jobs()
      iex> length(all)
      2
  """
  @spec list_jobs(keyword()) :: {:ok, [Job.t()]} | {:error, term()}
  def list_jobs(opts \\ []), do: backend_module().list_jobs(opts)

  @doc """
  Lists one page of jobs with the total count. Calls `c:list_jobs_page/1`.

  When the backend omits the callback, filters, sorts and pages the result of
  `list_jobs/1` in memory.

  ## Arguments

    * `opts` - options.

  ## Options

    * `:queue` - only jobs of this queue (atom). Default: all queues.
    * `:states` - only jobs in these states (list of atoms). Default: all states.
    * `:limit` - page size. Default `50`.
    * `:offset` - jobs to skip. Default `0`.
    * `:order` - `:newest` (default) or `:oldest`, by `inserted_at`.

  ## Returns

    * `{:ok, %{jobs: jobs, total: total}}` - the page, and the count of matching jobs
      before paging.
    * `{:error, reason}` - the query failed.

  ## Examples

      iex> jobs = for n <- 1..3, do: Kathikon.Job.build(MyApp.ImportWorker, %{"n" => n}, [])
      iex> {:ok, _} = Kathikon.Storage.insert_jobs(jobs)
      iex> {:ok, %{jobs: page, total: total}} = Kathikon.Storage.list_jobs_page(limit: 2)
      iex> {length(page), total}
      {2, 3}
      iex> {:ok, %{total: 0}} = Kathikon.Storage.list_jobs_page(states: [:running])
  """
  @spec list_jobs_page(keyword()) ::
          {:ok, %{jobs: [Job.t()], total: non_neg_integer()}} | {:error, term()}
  def list_jobs_page(opts \\ []) do
    if exports?(:list_jobs_page, 1),
      do: backend_module().list_jobs_page(opts),
      else: list_jobs_page_fallback(opts)
  end

  @doc """
  Lists jobs in the dead-letter state. Calls `c:list_dead_jobs/1`.

  ## Arguments

    * `opts` - options as for `list_jobs/1`. `:state` is forced to `:dead`.

  ## Returns

    * `{:ok, jobs}` - the dead jobs.
    * `{:error, reason}` - the query failed.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.FlakyWorker, %{}, max_attempts: 1)
      iex> {:ok, _} = Kathikon.Storage.insert(job)
      iex> claimant = %{node: node(), pid: "doc", claimed_at: DateTime.utc_now(), dispatcher_id: self()}
      iex> {:ok, [_running]} = Kathikon.Storage.claim_and_start_available_jobs(:default, 1, claimant)
      iex> {:ok, _dead} = Kathikon.Storage.fail_job(job.id, :timeout, %{attempt: 1})
      iex> {:ok, dead} = Kathikon.Storage.list_dead_jobs()
      iex> Enum.map(dead, & &1.id) == [job.id]
      true
  """
  @spec list_dead_jobs(keyword()) :: {:ok, [Job.t()]} | {:error, term()}
  def list_dead_jobs(opts \\ []), do: backend_module().list_dead_jobs(opts)

  # -- facade: claiming ----------------------------------------------------------

  @doc """
  Claims the next due job of a queue and starts it. Calls `c:claim/2`.

  ## Arguments

    * `queue` - the queue name (atom).
    * `now` - the time that decides which jobs are due.

  ## Returns

    * `{:ok, job}` - the job, now `:running`.
    * `:not_found` - no job is due.
    * `{:error, reason}` - the claim failed.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, _} = Kathikon.Storage.insert(job)
      iex> {:ok, running} = Kathikon.Storage.claim(:default, DateTime.utc_now())
      iex> {running.id == job.id, running.state}
      {true, :running}
      iex> Kathikon.Storage.claim(:default, DateTime.utc_now())
      :not_found
  """
  @spec claim(atom(), DateTime.t()) :: {:ok, Job.t()} | :not_found | {:error, term()}
  def claim(queue, now), do: backend_module().claim(queue, now)

  @doc """
  Claims one job for a claimant. Calls `c:claim_job/2`.

  ## Arguments

    * `job_id` - the job id.
    * `claimant` - a `t:claimant/0`.

  ## Returns

    * `{:ok, job}` - the `:claimed` job. A repeat call with the same `:dispatcher_id`
      returns the job unchanged.
    * `{:error, :not_found}` - no such job.
    * `{:error, :already_claimed}` - claimed by another `:dispatcher_id`.
    * `{:error, :not_claimable}` - not `:available` or `:retryable`, or not yet due.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, id} = Kathikon.Storage.insert_job(job)
      iex> claimant = %{node: node(), pid: "doc", claimed_at: DateTime.utc_now(), dispatcher_id: :a}
      iex> {:ok, claimed} = Kathikon.Storage.claim_job(id, claimant)
      iex> claimed.state
      :claimed
      iex> Kathikon.Storage.claim_job(id, %{claimant | dispatcher_id: :b})
      {:error, :already_claimed}
      iex> Kathikon.Storage.claim_job("missing", claimant)
      {:error, :not_found}
  """
  @spec claim_job(String.t(), claimant()) ::
          {:ok, Job.t()}
          | {:error, :not_found | :already_claimed | :not_claimable | term()}
  def claim_job(id, claimant), do: backend_module().claim_job(id, claimant)

  @doc """
  Claims up to `limit` due jobs of a queue. Calls `c:claim_available_jobs/3`.

  Highest `priority` first, then oldest `available_at`.

  ## Arguments

    * `queue` - the queue name (atom).
    * `limit` - a positive integer.
    * `claimant` - a `t:claimant/0`.

  ## Returns

    * `{:ok, jobs}` - the `:claimed` jobs, possibly `[]`.
    * `{:error, reason}` - nothing is claimed.

  ## Examples

      iex> low = Kathikon.Job.build(MyApp.EmailWorker, %{}, priority: 0)
      iex> high = Kathikon.Job.build(MyApp.EmailWorker, %{}, priority: 5)
      iex> {:ok, _} = Kathikon.Storage.insert_jobs([low, high])
      iex> claimant = %{node: node(), pid: "doc", claimed_at: DateTime.utc_now(), dispatcher_id: self()}
      iex> {:ok, [first]} = Kathikon.Storage.claim_available_jobs(:default, 1, claimant)
      iex> {first.id == high.id, first.state}
      {true, :claimed}
  """
  @spec claim_available_jobs(atom(), pos_integer(), claimant()) ::
          {:ok, [Job.t()]} | {:error, term()}
  def claim_available_jobs(queue, limit, claimant),
    do: backend_module().claim_available_jobs(queue, limit, claimant)

  @doc """
  Claims and starts up to `limit` due jobs of a queue in one step. Calls
  `c:claim_and_start_available_jobs/3`.

  Dispatchers poll with this function.

  ## Arguments

    * `queue` - the queue name (atom).
    * `limit` - a positive integer.
    * `claimant` - a `t:claimant/0`.

  ## Returns

    * `{:ok, jobs}` - the `:running` jobs, possibly `[]`.
    * `{:error, reason}` - nothing is claimed.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, _} = Kathikon.Storage.insert(job)
      iex> claimant = %{node: node(), pid: "doc", claimed_at: DateTime.utc_now(), dispatcher_id: self()}
      iex> {:ok, [running]} = Kathikon.Storage.claim_and_start_available_jobs(:default, 5, claimant)
      iex> {running.id == job.id, running.state}
      {true, :running}
      iex> Kathikon.Storage.claim_and_start_available_jobs(:default, 5, claimant)
      {:ok, []}
  """
  @spec claim_and_start_available_jobs(atom(), pos_integer(), claimant()) ::
          {:ok, [Job.t()]} | {:error, term()}
  def claim_and_start_available_jobs(queue, limit, claimant),
    do: backend_module().claim_and_start_available_jobs(queue, limit, claimant)

  @doc """
  Moves a `:claimed` job to `:running`. Calls `c:start_job/3`.

  ## Arguments

    * `job` - the claimed `t:Kathikon.Job.t/0`. Only its `id` is used.
    * `claimant` - a `t:claimant/0`.
    * `now` - the start time. Default `DateTime.utc_now()`.

  ## Returns

    * `{:ok, job}` - the `:running` job.
    * `{:error, :not_found}` - no such job.
    * `{:error, {:invalid_state, state}}` - the stored job is not `:claimed`.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, id} = Kathikon.Storage.insert_job(job)
      iex> claimant = %{node: node(), pid: "doc", claimed_at: DateTime.utc_now(), dispatcher_id: self()}
      iex> {:ok, claimed} = Kathikon.Storage.claim_job(id, claimant)
      iex> {:ok, running} = Kathikon.Storage.start_job(claimed, claimant)
      iex> running.state
      :running
      iex> Kathikon.Storage.start_job(running, claimant)
      {:error, {:invalid_state, :running}}
  """
  @spec start_job(Job.t(), claimant(), DateTime.t()) :: {:ok, Job.t()} | {:error, term()}
  def start_job(job, claimant, now \\ DateTime.utc_now()),
    do: backend_module().start_job(job, claimant, now)

  # -- facade: transitions ---------------------------------------------------------

  @doc """
  Returns a running job to `:scheduled`. Calls `c:defer_job/3`.

  ## Arguments

    * `id` - the job id.
    * `scheduled_at` - when the job becomes due (`DateTime`).
    * `metadata` - a `t:metadata/0` map.

  ## Returns

    * `{:ok, job}` - the `:scheduled` job.
    * `{:error, :not_found}` - no such job.
    * `{:error, {:invalid_state, state}}` - the job is not `:running`.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, _} = Kathikon.Storage.insert(job)
      iex> claimant = %{node: node(), pid: "doc", claimed_at: DateTime.utc_now(), dispatcher_id: self()}
      iex> {:ok, [_running]} = Kathikon.Storage.claim_and_start_available_jobs(:default, 1, claimant)
      iex> at = DateTime.add(DateTime.utc_now(), 3600, :second)
      iex> {:ok, deferred} = Kathikon.Storage.defer_job(job.id, at, %{seconds: 3600})
      iex> deferred.state
      :scheduled
      iex> Kathikon.Storage.defer_job(job.id, at, %{})
      {:error, {:invalid_state, :scheduled}}
  """
  @spec defer_job(String.t(), DateTime.t(), metadata()) :: {:ok, Job.t()} | {:error, term()}
  def defer_job(id, scheduled_at, metadata),
    do: backend_module().defer_job(id, scheduled_at, metadata)

  @doc """
  Marks a running job `:completed`. Calls `c:complete_job/3`.

  ## Arguments

    * `id` - the job id.
    * `result` - the worker's return value. Stored when the job's `result_mode` is
      `:store`.
    * `metadata` - a `t:metadata/0` map. `:attempt` sets the job's `attempts`.

  ## Returns

    * `{:ok, job}` - the `:completed` job.
    * `{:error, :not_found}` - no such job.
    * `{:error, {:invalid_state, state}}` - the job is not `:running` or
      `:waiting_for_children`.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.ReportWorker, %{}, [])
      iex> {:ok, _} = Kathikon.Storage.insert(job)
      iex> claimant = %{node: node(), pid: "doc", claimed_at: DateTime.utc_now(), dispatcher_id: self()}
      iex> {:ok, [_running]} = Kathikon.Storage.claim_and_start_available_jobs(:default, 1, claimant)
      iex> {:ok, done} = Kathikon.Storage.complete_job(job.id, %{rows: 3}, %{attempt: 1})
      iex> {done.state, done.result, done.attempts}
      {:completed, %{rows: 3}, 1}
      iex> Kathikon.Storage.complete_job(job.id, :ok, %{})
      {:error, {:invalid_state, :completed}}
  """
  @spec complete_job(String.t(), term(), metadata()) :: {:ok, Job.t()} | {:error, term()}
  def complete_job(id, result, metadata), do: backend_module().complete_job(id, result, metadata)

  @doc """
  Records a failed attempt of a running job. Calls `c:fail_job/3`.

  The job becomes `:retryable`, or `:dead` when the attempt reaches `max_attempts`.

  ## Arguments

    * `id` - the job id.
    * `error` - any term describing the failure.
    * `metadata` - a `t:metadata/0` map. `:attempt` is the attempt number that failed.

  ## Returns

    * `{:ok, job}` - the `:retryable` or `:dead` job.
    * `{:error, :not_found}` - no such job.
    * `{:error, {:invalid_state, state}}` - the job is not `:running` or
      `:waiting_for_children`.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.FlakyWorker, %{}, max_attempts: 2)
      iex> {:ok, _} = Kathikon.Storage.insert(job)
      iex> claimant = %{node: node(), pid: "doc", claimed_at: DateTime.utc_now(), dispatcher_id: self()}
      iex> {:ok, [_running]} = Kathikon.Storage.claim_and_start_available_jobs(:default, 1, claimant)
      iex> {:ok, retry} = Kathikon.Storage.fail_job(job.id, :timeout, %{attempt: 1})
      iex> {retry.state, retry.attempts, retry.last_error}
      {:retryable, 1, ":timeout"}
  """
  @spec fail_job(String.t(), term(), metadata()) :: {:ok, Job.t()} | {:error, term()}
  def fail_job(id, error, metadata), do: backend_module().fail_job(id, error, metadata)

  @doc """
  Makes a job runnable again, now or after a delay. Calls `c:retry_job/2`.

  ## Arguments

    * `id` - the job id.
    * `opts` - options.

  ## Options

    * `:in` - seconds before the job is due. Integer, default `0`. A positive value
      makes the job `:scheduled`, otherwise `:available`.

  ## Returns

    * `{:ok, job}` - the job.
    * `{:error, :not_found}` - no such job.
    * `{:error, {:invalid_state, state}}` - the job is not `:retryable`, `:failed` or
      `:dead`.
    * `{:error, {:invalid_transition, from, to}}` - the state machine rejects the move
      (the case for `:failed` and `:dead` jobs on the built-in backends).

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.FlakyWorker, %{}, max_attempts: 3)
      iex> {:ok, _} = Kathikon.Storage.insert(job)
      iex> claimant = %{node: node(), pid: "doc", claimed_at: DateTime.utc_now(), dispatcher_id: self()}
      iex> {:ok, [_running]} = Kathikon.Storage.claim_and_start_available_jobs(:default, 1, claimant)
      iex> {:ok, _retryable} = Kathikon.Storage.fail_job(job.id, :timeout, %{attempt: 1})
      iex> {:ok, retried} = Kathikon.Storage.retry_job(job.id, in: 60)
      iex> retried.state
      :scheduled
      iex> Kathikon.Storage.retry_job(job.id)
      {:error, {:invalid_state, :scheduled}}
  """
  @spec retry_job(String.t(), keyword()) :: {:ok, Job.t()} | {:error, term()}
  def retry_job(id, opts \\ []), do: backend_module().retry_job(id, opts)

  @doc """
  Marks a job `:discarded`, without retry. Calls `c:discard_job/3`.

  ## Arguments

    * `id` - the job id.
    * `reason` - any term.
    * `metadata` - a `t:metadata/0` map.

  ## Returns

    * `{:ok, job}` - the `:discarded` job. Discarding a discarded job returns it
      unchanged.
    * `{:error, :not_found}` - no such job.
    * `{:error, {:invalid_transition, from, :discarded}}` - the state machine rejects
      the move. Built-in backends accept `:running` and `:failed` only.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, _} = Kathikon.Storage.insert(job)
      iex> claimant = %{node: node(), pid: "doc", claimed_at: DateTime.utc_now(), dispatcher_id: self()}
      iex> {:ok, [_running]} = Kathikon.Storage.claim_and_start_available_jobs(:default, 1, claimant)
      iex> {:ok, discarded} = Kathikon.Storage.discard_job(job.id, :bad_input, %{})
      iex> discarded.state
      :discarded
  """
  @spec discard_job(String.t(), term(), metadata()) :: {:ok, Job.t()} | {:error, term()}
  def discard_job(id, reason, metadata), do: backend_module().discard_job(id, reason, metadata)

  @doc """
  Cancels a job that has not started. Calls `c:cancel_job/3`.

  ## Arguments

    * `id` - the job id.
    * `reason` - any term.
    * `metadata` - a `t:metadata/0` map.

  ## Returns

    * `{:ok, job}` - the `:cancelled` job.
    * `{:error, :not_found}` - no such job.
    * `{:error, :running}` - a running job cannot be cancelled.
    * `{:error, {:invalid_state, state}}` - the job is already finished.
    * `{:error, {:invalid_transition, from, :cancelled}}` - any other state.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, _} = Kathikon.Storage.insert(job)
      iex> {:ok, cancelled} = Kathikon.Storage.cancel_job(job.id, :user_request, %{})
      iex> cancelled.state
      :cancelled
      iex> Kathikon.Storage.cancel_job(job.id, :again, %{})
      {:error, {:invalid_state, :cancelled}}
  """
  @spec cancel_job(String.t(), term(), metadata()) :: {:ok, Job.t()} | {:error, term()}
  def cancel_job(id, reason, metadata), do: backend_module().cancel_job(id, reason, metadata)

  @doc """
  Moves a job straight to the dead-letter state. Calls `c:move_to_dead_letter/3`.

  ## Arguments

    * `id` - the job id.
    * `reason` - any term.
    * `metadata` - a `t:metadata/0` map.

  ## Returns

    * `{:ok, job}` - the `:dead` job.
    * `{:error, :not_found}` - no such job.
    * `{:error, {:invalid_state, state}}` - the job is not `:failed`, `:running` or
      `:retryable`.
    * `{:error, {:invalid_transition, from, to}}` - the state machine rejects the move
      (the case for `:retryable` on the built-in backends).

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, _} = Kathikon.Storage.insert(job)
      iex> claimant = %{node: node(), pid: "doc", claimed_at: DateTime.utc_now(), dispatcher_id: self()}
      iex> {:ok, [_running]} = Kathikon.Storage.claim_and_start_available_jobs(:default, 1, claimant)
      iex> {:ok, dead} = Kathikon.Storage.move_to_dead_letter(job.id, :manual, %{})
      iex> dead.state
      :dead
  """
  @spec move_to_dead_letter(String.t(), term(), metadata()) ::
          {:ok, Job.t()} | {:error, term()}
  def move_to_dead_letter(id, reason, metadata),
    do: backend_module().move_to_dead_letter(id, reason, metadata)

  # -- facade: history -------------------------------------------------------------

  @doc """
  Stores a history event. Calls `c:insert_history_event/2`.

  ## Arguments

    * `job_id` - the job id. Pass the same value as `event.job_id`.
    * `event` - a `t:history_event/0`.

  ## Returns

    * `:ok`
    * `{:error, reason}` - the write failed.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, _} = Kathikon.Storage.insert(job)
      iex> event = %{id: "e1", job_id: job.id, event: :rerun_requested, from_state: :available, to_state: :available, metadata: %{}, inserted_at: DateTime.utc_now()}
      iex> Kathikon.Storage.insert_history_event(job.id, event)
      :ok
      iex> {:ok, events} = Kathikon.Storage.list_history(job.id)
      iex> Enum.map(events, & &1.event)
      [:inserted, :rerun_requested]
  """
  @spec insert_history_event(String.t(), history_event()) :: :ok | {:error, term()}
  def insert_history_event(job_id, event),
    do: backend_module().insert_history_event(job_id, event)

  @doc """
  Lists the history of a job, oldest event first. Calls `c:list_history/1`.

  ## Arguments

    * `job_id` - the job id.

  ## Returns

    * `{:ok, events}` - a list of `t:history_event/0`. `[]` for an unknown job.
    * `{:error, reason}` - the query failed.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, _} = Kathikon.Storage.insert(job)
      iex> {:ok, _} = Kathikon.Storage.cancel_job(job.id, :user_request, %{})
      iex> {:ok, events} = Kathikon.Storage.list_history(job.id)
      iex> Enum.map(events, & &1.event)
      [:inserted, :cancelled]
      iex> Kathikon.Storage.list_history("missing")
      {:ok, []}
  """
  @spec list_history(String.t()) :: {:ok, [history_event()]} | {:error, term()}
  def list_history(job_id), do: backend_module().list_history(job_id)

  # -- facade: scheduling and pruning ------------------------------------------------

  @doc """
  Moves due scheduled jobs to `:available`. Calls `c:promote_scheduled/1`.

  ## Arguments

    * `now` - the reference time (`DateTime`). Jobs with `scheduled_at` at or before it
      are promoted.

  ## Returns

  The number of jobs promoted.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, schedule_in: 3600)
      iex> {:ok, _} = Kathikon.Storage.insert(job)
      iex> Kathikon.Storage.promote_scheduled(DateTime.utc_now())
      0
      iex> later = DateTime.add(DateTime.utc_now(), 7200, :second)
      iex> Kathikon.Storage.promote_scheduled(later)
      1
      iex> {:ok, promoted} = Kathikon.Storage.fetch(job.id)
      iex> promoted.state
      :available
  """
  @spec promote_scheduled(DateTime.t()) :: non_neg_integer()
  def promote_scheduled(now), do: backend_module().promote_scheduled(now)

  @doc """
  Lists finished jobs old enough to delete. Calls `c:prunable_jobs/1`.

  Only `:completed`, `:cancelled` and `:discarded` jobs qualify.

  ## Arguments

    * `cutoff` - jobs that finished at or before this time (`DateTime`) are returned.

  ## Returns

  A list of `t:Kathikon.Job.t/0`.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, _} = Kathikon.Storage.insert(job)
      iex> {:ok, _} = Kathikon.Storage.cancel_job(job.id, :user_request, %{})
      iex> past = DateTime.add(DateTime.utc_now(), -3600, :second)
      iex> Kathikon.Storage.prunable_jobs(past)
      []
      iex> future = DateTime.add(DateTime.utc_now(), 60, :second)
      iex> Enum.map(Kathikon.Storage.prunable_jobs(future), & &1.id) == [job.id]
      true
  """
  @spec prunable_jobs(DateTime.t()) :: [Job.t()]
  def prunable_jobs(cutoff), do: backend_module().prunable_jobs(cutoff)

  @doc """
  Deletes up to `limit` prunable jobs, oldest first. Calls `c:prune/2`.

  When the backend omits the callback, it lists the prunable jobs with
  `c:prunable_jobs/1` and deletes the oldest `limit` of them one at a time with
  `c:delete/1`.

  ## Arguments

    * `cutoff` - jobs finished at or before this time (`DateTime`) are deleted.
    * `limit` - the most jobs to delete, a positive integer.

  ## Returns

  `{count, pruned}`, with one `t:pruned_job/0` per deleted job.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, _} = Kathikon.Storage.insert(job)
      iex> {:ok, _} = Kathikon.Storage.cancel_job(job.id, :user_request, %{})
      iex> future = DateTime.add(DateTime.utc_now(), 60, :second)
      iex> {1, [pruned]} = Kathikon.Storage.prune(future, 10)
      iex> {pruned.id == job.id, pruned.state}
      {true, :cancelled}
      iex> Kathikon.Storage.fetch(job.id)
      {:error, :not_found}
  """
  @spec prune(DateTime.t(), pos_integer()) :: {non_neg_integer(), [pruned_job()]}
  def prune(cutoff, limit) when is_integer(limit) and limit > 0 do
    if exports?(:prune, 2),
      do: backend_module().prune(cutoff, limit),
      else: prune_with(backend_module(), cutoff, limit)
  end

  @doc false
  # Prunes through `prunable_jobs/1` and `delete/1` of `module`. Used for backends
  # and pruner `:storage` modules without `c:prune/2`.
  @spec prune_with(module(), DateTime.t(), pos_integer()) :: {non_neg_integer(), [pruned_job()]}
  def prune_with(module, cutoff, limit) do
    pruned =
      cutoff
      |> module.prunable_jobs()
      |> Enum.sort_by(&finished_at_usec/1)
      |> Enum.take(limit)
      |> Enum.map(fn job ->
        module.delete(job.id)
        %{id: job.id, queue: job.queue, state: job.state}
      end)

    {length(pruned), pruned}
  end

  defp finished_at_usec(job) do
    case job.completed_at || job.discarded_at || job.cancelled_at || job.inserted_at do
      %DateTime{} = at -> DateTime.to_unix(at, :microsecond)
      _ -> 0
    end
  end

  @doc """
  Removes a job with its history and uniqueness record. Calls `c:delete/1`.

  ## Arguments

    * `id` - the job id.

  Returns `:ok`, also for an unknown id, or `{:error, reason}` when the backend fails.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, _} = Kathikon.Storage.insert(job)
      iex> Kathikon.Storage.delete(job.id)
      :ok
      iex> Kathikon.Storage.fetch(job.id)
      {:error, :not_found}
      iex> Kathikon.Storage.list_history(job.id)
      {:ok, []}
  """
  @spec delete(String.t()) :: :ok | {:error, term()}
  def delete(id), do: backend_module().delete(id)

  # -- facade: batches -----------------------------------------------------------------

  @doc """
  Reads a batch record. Calls `c:fetch_batch/1`.

  ## Arguments

    * `batch_id` - the batch id.

  ## Returns

    * `{:ok, batch}` - a `t:batch/0`.
    * `{:error, :not_found}` - no such batch.

  ## Examples

      iex> Kathikon.Storage.fetch_batch("missing")
      {:error, :not_found}
      iex> {:ok, _} = Kathikon.Storage.write_batch(%{batch_id: "b1", status: :running})
      iex> {:ok, batch} = Kathikon.Storage.fetch_batch("b1")
      iex> batch.status
      :running
  """
  @spec fetch_batch(String.t()) :: {:ok, batch()} | {:error, term()}
  def fetch_batch(batch_id), do: backend_module().fetch_batch(batch_id)

  @doc """
  Lists every batch record. Calls `c:list_batches/0`.

  Returns a list of `t:batch/0`, in unspecified order.

  ## Examples

      iex> {:ok, _} = Kathikon.Storage.write_batch(%{batch_id: "b1", status: :running})
      iex> Enum.map(Kathikon.Storage.list_batches(), & &1.batch_id)
      ["b1"]
  """
  @spec list_batches() :: [batch()]
  def list_batches, do: backend_module().list_batches()

  @doc """
  Stores a batch record, replacing one with the same id. Calls `c:write_batch/1`.

  ## Arguments

    * `batch` - a `t:batch_attrs/0`. Only `:batch_id` is required by the built-in backends.

  ## Returns

    * `{:ok, batch}` - the stored map.
    * `{:error, reason}` - the write failed, or `:batch_id` is missing.

  ## Examples

      iex> {:ok, _} = Kathikon.Storage.write_batch(%{batch_id: "b1", status: :running})
      iex> {:ok, _} = Kathikon.Storage.write_batch(%{batch_id: "b1", status: :completed})
      iex> {:ok, batch} = Kathikon.Storage.fetch_batch("b1")
      iex> batch.status
      :completed
  """
  @spec write_batch(batch_attrs()) :: {:ok, batch_attrs()} | {:error, term()}
  def write_batch(batch), do: backend_module().write_batch(batch)

  @doc """
  Opens a streaming batch for a running parent. Calls `c:open_batch/2`.

  ## Arguments

    * `parent_job_id` - the id of a `:running` job.
    * `batch_attrs` - a `t:batch_attrs/0`.

  ## Returns

    * `{:ok, batch}` - the `:loading` batch.
    * `{:error, :not_found}` - no such parent.
    * `{:error, {:invalid_state, state}}` - the parent is not `:running`.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, _} = Kathikon.Storage.insert(job)
      iex> claimant = %{node: node(), pid: "doc", claimed_at: DateTime.utc_now(), dispatcher_id: self()}
      iex> {:ok, [_running]} = Kathikon.Storage.claim_and_start_available_jobs(:default, 1, claimant)
      iex> {:ok, batch} = Kathikon.Storage.open_batch(job.id, %{batch_id: "b1"})
      iex> {batch.status, batch.pending_count}
      {:loading, 0}
      iex> Kathikon.Storage.open_batch("missing", %{batch_id: "b2"})
      {:error, :not_found}
  """
  @spec open_batch(String.t(), batch_attrs()) :: {:ok, batch()} | {:error, term()}
  def open_batch(parent_id, batch_attrs),
    do: backend_module().open_batch(parent_id, batch_attrs)

  @doc """
  Seals a `:loading` batch. Calls `c:close_batch/1`.

  ## Arguments

    * `batch_id` - the batch id.

  ## Returns

  A `t:batch_intent/0`. Errors are `{:error, :not_found}`, `{:error, :closed}` and
  `{:error, {:invalid_state, state}}`.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, _} = Kathikon.Storage.insert(job)
      iex> claimant = %{node: node(), pid: "doc", claimed_at: DateTime.utc_now(), dispatcher_id: self()}
      iex> {:ok, [_running]} = Kathikon.Storage.claim_and_start_available_jobs(:default, 1, claimant)
      iex> {:ok, _} = Kathikon.Storage.open_batch(job.id, %{batch_id: "b1"})
      iex> child = Kathikon.Job.build(MyApp.ImportWorker, %{}, batch_id: "b1", parent_job_id: job.id)
      iex> {:ok, %{ids: ids}} = Kathikon.Storage.insert_jobs([child], batch_id: "b1")
      iex> {:ok, :pending, batch} = Kathikon.Storage.close_batch("b1")
      iex> {batch.status, batch.child_job_ids == ids}
      {:running, true}
      iex> Kathikon.Storage.close_batch("b1")
      {:error, :closed}
  """
  @spec close_batch(String.t()) :: batch_intent()
  def close_batch(batch_id), do: backend_module().close_batch(batch_id)

  @doc """
  Attaches inserted jobs to a `:loading` batch. Calls `c:record_batch_appended/2`.

  ## Arguments

    * `batch_id` - the batch id.
    * `ids` - the job ids to attach.

  ## Returns

    * `{:ok, batch}` - the updated batch.
    * `{:error, :not_found}` - no such batch.
    * `{:error, :closed}` - the batch is not `:loading`.

  ## Examples

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, _} = Kathikon.Storage.insert(job)
      iex> claimant = %{node: node(), pid: "doc", claimed_at: DateTime.utc_now(), dispatcher_id: self()}
      iex> {:ok, [_running]} = Kathikon.Storage.claim_and_start_available_jobs(:default, 1, claimant)
      iex> {:ok, _} = Kathikon.Storage.open_batch(job.id, %{batch_id: "b1"})
      iex> {:ok, batch} = Kathikon.Storage.record_batch_appended("b1", ["child-1", "child-2"])
      iex> {batch.pending_count, batch.expected_count}
      {2, 2}
      iex> Kathikon.Storage.record_batch_appended("missing", [])
      {:error, :not_found}
  """
  @spec record_batch_appended(String.t(), [String.t()]) :: {:ok, batch()} | {:error, term()}
  def record_batch_appended(batch_id, ids),
    do: backend_module().record_batch_appended(batch_id, ids)

  @doc """
  Opens and seals a batch, inserting its children atomically. Calls `c:start_batch/3`.

  ## Arguments

    * `parent_job_id` - the id of a `:running` job.
    * `child_jobs` - a list of `t:Kathikon.Job.t/0`.
    * `batch_attrs` - a `t:batch_attrs/0`.

  ## Returns

    * `{:ok, batch}` - the stored batch, with `pending_count` equal to the child count.
    * `{:error, :not_found}` - no such parent.
    * `{:error, {:invalid_state, state}}` - the parent is not `:running`.
    * `{:error, {:already_exists, id}}` - a child id is already stored.

  ## Examples

      iex> parent = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, _} = Kathikon.Storage.insert(parent)
      iex> claimant = %{node: node(), pid: "doc", claimed_at: DateTime.utc_now(), dispatcher_id: self()}
      iex> {:ok, [_running]} = Kathikon.Storage.claim_and_start_available_jobs(:default, 1, claimant)
      iex> children = for n <- 1..2, do: Kathikon.Job.build(MyApp.ImportWorker, %{"n" => n}, batch_id: "b1", parent_job_id: parent.id)
      iex> {:ok, batch} = Kathikon.Storage.start_batch(parent.id, children, %{batch_id: "b1"})
      iex> batch.pending_count
      2
      iex> {:ok, waiting} = Kathikon.Storage.fetch(parent.id)
      iex> waiting.state
      :waiting_for_children
  """
  @spec start_batch(String.t(), [Job.t()], batch_attrs()) ::
          {:ok, batch()} | {:error, term()}
  def start_batch(parent_job_id, child_jobs, batch_attrs),
    do: backend_module().start_batch(parent_job_id, child_jobs, batch_attrs)

  @doc """
  Counts a finished child against its batch. Calls `c:record_batch_child_finished/1`.

  ## Arguments

    * `child_job` - the finished `t:Kathikon.Job.t/0`. Its `batch_id` selects the batch.

  ## Returns

  A `t:batch_intent/0`. A child without `batch_id` returns `{:ok, :ignored}`.

  ## Examples

      iex> parent = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
      iex> {:ok, _} = Kathikon.Storage.insert(parent)
      iex> claimant = %{node: node(), pid: "doc", claimed_at: DateTime.utc_now(), dispatcher_id: self()}
      iex> {:ok, [_running]} = Kathikon.Storage.claim_and_start_available_jobs(:default, 1, claimant)
      iex> attrs = %{batch_id: "b1", status: :running, success_count: 0, failure_count: 0, cancelled_count: 0, success_policy: :all_succeeded}
      iex> child = Kathikon.Job.build(MyApp.ImportWorker, %{}, batch_id: "b1", parent_job_id: parent.id)
      iex> {:ok, _batch} = Kathikon.Storage.start_batch(parent.id, [child], attrs)
      iex> {:ok, [_running_child]} = Kathikon.Storage.claim_and_start_available_jobs(:default, 1, claimant)
      iex> {:ok, done} = Kathikon.Storage.complete_job(child.id, :ok, %{attempt: 1})
      iex> {:ok, :complete, batch, _parent} = Kathikon.Storage.record_batch_child_finished(done)
      iex> batch.success_count
      1
      iex> Kathikon.Storage.record_batch_child_finished(done)
      {:ok, :already_finished}
      iex> Kathikon.Storage.record_batch_child_finished(parent)
      {:ok, :ignored}
  """
  @spec record_batch_child_finished(Job.t()) :: batch_intent()
  def record_batch_child_finished(child_job),
    do: backend_module().record_batch_child_finished(child_job)

  # -- facade: schedules ---------------------------------------------------------------

  @doc """
  Stores a recurring schedule, replacing one with the same id. Calls
  `c:write_schedule/1`.

  ## Arguments

    * `schedule` - a `t:schedule/0`. `:id` is required.

  ## Returns

    * `{:ok, schedule}` - the stored schedule.
    * `{:error, reason}` - the write failed, or `:id` is missing.

  ## Examples

      iex> {:ok, schedule} = Kathikon.Storage.write_schedule(%{id: "nightly", cron: "0 3 * * *", worker: MyApp.DigestWorker, args: %{}, queue: :default})
      iex> schedule.id
      "nightly"
      iex> {:ok, _} = Kathikon.Storage.write_schedule(%{id: "nightly", cron: "0 4 * * *"})
      iex> {:ok, stored} = Kathikon.Storage.fetch_schedule("nightly")
      iex> stored.cron
      "0 4 * * *"
  """
  @spec write_schedule(schedule()) :: {:ok, schedule()} | {:error, term()}
  def write_schedule(schedule), do: backend_module().write_schedule(schedule)

  @doc """
  Reads a schedule. Calls `c:fetch_schedule/1`.

  ## Arguments

    * `id` - the schedule id.

  ## Returns

    * `{:ok, schedule}` - a `t:schedule/0`.
    * `{:error, :not_found}` - no such schedule.

  ## Examples

      iex> Kathikon.Storage.fetch_schedule("nightly")
      {:error, :not_found}
      iex> {:ok, _} = Kathikon.Storage.write_schedule(%{id: "nightly", cron: "0 3 * * *"})
      iex> Kathikon.Storage.fetch_schedule("nightly")
      {:ok, %{id: "nightly", cron: "0 3 * * *"}}
  """
  @spec fetch_schedule(String.t()) :: {:ok, schedule()} | {:error, term()}
  def fetch_schedule(id), do: backend_module().fetch_schedule(id)

  @doc """
  Removes a schedule. Calls `c:delete_schedule/1`.

  ## Arguments

    * `id` - the schedule id.

  Returns `:ok`, also for an unknown id, or `{:error, reason}` when the backend fails.

  ## Examples

      iex> {:ok, _} = Kathikon.Storage.write_schedule(%{id: "nightly", cron: "0 3 * * *"})
      iex> Kathikon.Storage.delete_schedule("nightly")
      :ok
      iex> Kathikon.Storage.fetch_schedule("nightly")
      {:error, :not_found}
  """
  @spec delete_schedule(String.t()) :: :ok
  def delete_schedule(id), do: backend_module().delete_schedule(id)

  @doc """
  Lists every schedule. Calls `c:list_schedules/0`.

  Returns a list of `t:schedule/0`, in unspecified order.

  ## Examples

      iex> {:ok, _} = Kathikon.Storage.write_schedule(%{id: "nightly", cron: "0 3 * * *"})
      iex> Enum.map(Kathikon.Storage.list_schedules(), & &1.id)
      ["nightly"]
  """
  @spec list_schedules() :: [schedule()]
  def list_schedules, do: backend_module().list_schedules()

  @doc """
  Runs a function on a schedule while holding a write lock on it. Calls
  `c:lock_schedule/2`.

  When the backend omits the callback, it fetches the schedule, calls `fun` and
  writes the schedule `fun` returns, with no lock and no rollback: an
  `{:error, reason}` from `fun` then leaves whatever `fun` already wrote. That is
  safe only when one node runs the cron tick.

  ## Arguments

    * `id` - the schedule id.
    * `fun` - a `t:schedule_fun/0`.

  ## Returns

    * `{:ok, result}` - `fun` returned `{:write, _, result}` or `{:ok, result}`.
    * `{:error, :not_found}` - no such schedule.
    * `{:error, reason}` - `fun` returned `{:error, reason}`, or storage failed.

  ## Examples

      iex> {:ok, _} = Kathikon.Storage.write_schedule(%{id: "nightly", cron: "0 3 * * *"})
      iex> Kathikon.Storage.lock_schedule("nightly", fn schedule ->
      ...>   {:write, %{schedule | cron: "0 4 * * *"}, :moved}
      ...> end)
      {:ok, :moved}
      iex> {:ok, stored} = Kathikon.Storage.fetch_schedule("nightly")
      iex> stored.cron
      "0 4 * * *"
      iex> Kathikon.Storage.lock_schedule("nightly", fn _schedule -> {:error, :skipped} end)
      {:error, :skipped}
      iex> Kathikon.Storage.lock_schedule("missing", fn _schedule -> {:ok, :never} end)
      {:error, :not_found}
  """
  @spec lock_schedule(String.t(), schedule_fun()) :: {:ok, term()} | {:error, term()}
  def lock_schedule(id, fun) when is_function(fun, 1) do
    if exports?(:lock_schedule, 2),
      do: backend_module().lock_schedule(id, fun),
      else: lock_schedule_fallback(id, fun)
  end

  defp lock_schedule_fallback(id, fun) do
    with {:ok, schedule} <- fetch_schedule(id) do
      apply_schedule_fun_unlocked(fun.(schedule))
    end
  end

  defp apply_schedule_fun_unlocked({:write, updated, result}) do
    with {:ok, _} <- write_schedule(updated), do: {:ok, result}
  end

  defp apply_schedule_fun_unlocked({:ok, result}), do: {:ok, result}
  defp apply_schedule_fun_unlocked({:error, reason}), do: {:error, reason}

  # -- private -------------------------------------------------------------------------

  # `insert_many/2` always passes `:unique_opts`, usually all `false`. Only
  # entries with a real uniqueness map go through `insert_unique/2`, which
  # returns `:unique_not_supported` per entry when the backend lacks it.
  defp insert_jobs_fallback(jobs, opts) do
    on_error = Keyword.get(opts, :on_error, :continue)

    uniques =
      Stream.concat(Keyword.get(opts, :unique_opts) || [], Stream.repeatedly(fn -> false end))

    jobs
    |> Enum.zip(uniques)
    |> Enum.with_index()
    |> Enum.reduce_while({[], []}, fn {{job, unique}, index}, {ids, errors} ->
      case insert_prepared(job, fallback_unique(unique)) do
        {:ok, saved} ->
          {:cont, {[saved.id | ids], errors}}

        {:error, reason} when on_error == :abort ->
          {:halt, {:error, reason}}

        {:error, reason} ->
          {:cont, {ids, [{index, reason} | errors]}}
      end
    end)
    |> case do
      {:error, reason} ->
        {:error, reason}

      {ids, errors} ->
        {:ok, %{ids: Enum.reverse(ids), errors: Enum.reverse(errors)}}
    end
  end

  defp fallback_unique(%{fingerprint: _} = unique), do: unique
  defp fallback_unique(_other), do: false

  defp list_jobs_page_fallback(opts) do
    queue = Keyword.get(opts, :queue)
    states = Keyword.get(opts, :states)
    limit = Keyword.get(opts, :limit, 50)
    offset = Keyword.get(opts, :offset, 0)
    order = Keyword.get(opts, :order, :newest)

    with {:ok, jobs} <- list_jobs(if queue, do: [queue: queue], else: []) do
      filtered =
        jobs
        |> filter_jobs_by_states(states)
        |> sort_jobs_for_page(order)

      page = filtered |> Enum.drop(offset) |> Enum.take(limit)
      {:ok, %{jobs: page, total: length(filtered)}}
    end
  end

  defp filter_jobs_by_states(jobs, nil), do: jobs
  defp filter_jobs_by_states(jobs, states), do: Enum.filter(jobs, &(&1.state in states))

  defp sort_jobs_for_page(jobs, :newest) do
    Enum.sort_by(jobs, &job_page_sort_time/1, {:desc, DateTime})
  end

  defp sort_jobs_for_page(jobs, :oldest) do
    Enum.sort_by(jobs, &job_page_sort_time/1, DateTime)
  end

  defp job_page_sort_time(job) do
    job.inserted_at || job.available_at || DateTime.utc_now()
  end

  defp backend_module do
    Process.get(@storage_override) ||
      Application.get_env(:kathikon, @backend_key, Kathikon.Storage.Mnesia)
  end
end
