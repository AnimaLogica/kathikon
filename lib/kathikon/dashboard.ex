defmodule Kathikon.Dashboard do
  @moduledoc """
  Operations and reporting facade for dashboards, command-line tools and RPC consumers.

  The module has three groups of functions:

    * Read: `queue_summary/1`, `list_jobs/1`, `fetch_job/1`, `queue_status/1`.
      They return plain maps and lists that a UI can render directly.
    * Single-job and queue control: `pause_queue/1`, `resume_queue/1`,
      `cancel_job/2`, `retry_job/2`, `rerun_job/2`, `discard_job/2`. Each one
      calls the matching `Kathikon` function (or the storage backend for
      `discard_job/2`) and returns its result unchanged.
    * Bulk control: `pause_all/0`, `resume_all/0`, `cancel_jobs/1`, `retry_jobs/1`,
      `rerun_jobs/1`, `discard_jobs/1`, `purge_jobs/1`, `promote_now/0`, `prune_now/0`.

  `Kathikon.LiveDashboard.Page` and `mix kathikon.ops` are built on this
  module. Use `Kathikon.Dashboard.RPC` to call it on another node.

  ## Dashboard vocabulary

  A job has one of the states described in `docs/job_lifecycle.md`. The
  dashboard groups states into tabs (see `t:state_tab/0` and `states_for_tab/1`)
  and decides which actions apply to a state (`actions_for_state/1`).

  `queue_summary/1` reports counts by state (`:counts`) and by tab (`:ui_counts`).
  The queue list contains every queue in `config :kathikon, :queues` plus every
  queue that has at least one job in storage. Counts are only filled in for
  configured queues (see `queue_summary/1`).

  ## Bulk functions

  `cancel_jobs/1`, `retry_jobs/1`, `rerun_jobs/1` and `discard_jobs/1` act on every
  job that matches the filter. They continue after a failure and return
  `{:ok, %{succeeded: n, errors: [{job_id, reason}]}}`. They accept `:queue` and
  `:states`. An empty `:states` list matches every state. All of them read the
  matching jobs from storage first, so their cost grows with the number of jobs.

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.EmailWorker, %{"to" => "a@example.com"})
      iex> {:ok, rows} = Kathikon.Dashboard.queue_summary()
      iex> default = Enum.find(rows, &(&1.queue == :default))
      iex> {default.total, default.ui_counts.available}
      {1, 1}
      iex> {:ok, %{jobs: [row], total: 1}} =
      ...>   Kathikon.Dashboard.list_jobs(queue: :default, tab: :available, limit: 50)
      iex> {row.id == job.id, row.state, row.attempts_label}
      {true, :available, "0/3"}
      iex> {:ok, %{job: detail, history: _history}} = Kathikon.Dashboard.fetch_job(job.id)
      iex> detail.attempt
      0
      iex> Kathikon.Dashboard.cancel_jobs(queue: :default)
      {:ok, %{succeeded: 1, errors: []}}
  """

  alias Kathikon.{Config, Job, QueueControl, Report, Storage}

  @typedoc """
  A dashboard tab. Each tab selects a group of job states (see `states_for_tab/1`).

    * `:available`: `:scheduled`, `:available`.
    * `:executing`: `:claimed`, `:running`, `:waiting_for_children`.
    * `:retryable`: `:retryable`.
    * `:completed`: `:completed`.
    * `:cancelled`: `:cancelled`.
    * `:dead`: `:failed`, `:dead`. The matching key in `t:ui_counts/0` is `:failed`.
    * `:discarded`: `:discarded`.

  Example: `:retryable`.
  """
  @type state_tab ::
          :available
          | :executing
          | :retryable
          | :completed
          | :cancelled
          | :dead
          | :discarded

  @typedoc """
  A dashboard action that applies to a job in some state (see `actions_for_state/1`).

    * `:cancel`: `cancel_job/2`.
    * `:retry`: `retry_job/2`.
    * `:rerun`: `rerun_job/2`.
    * `:discard`: `discard_job/2`.
    * `:purge`: delete the job with `purge_jobs/1`.

  Example: `:retry`.
  """
  @type action :: :cancel | :retry | :rerun | :discard | :purge

  # Dialyzer: job map includes many struct fields; minimum key for contract is :attempt.
  @typedoc """
  A job as a plain map, from `Kathikon.Job.to_map/1`.

  The map has every field of `t:Kathikon.Job.t/0` (`:id`, `:queue`, `:worker`,
  `:args`, `:state`, `:result`, `:last_error`, `:attempts`, `:max_attempts`,
  `:inserted_at`, and the others) plus `:attempt`, a copy of `:attempts`.

  Only `:attempt` is part of the contract. Example (shortened):

      %{id: "5b0c7f1e8a2d4c36b9e1f07a3d5c8e24", state: :available,
        queue: :default, worker: MyApp.EmailWorker, attempts: 0, attempt: 0}
  """
  @type job_map :: %{attempt: non_neg_integer()}

  @typedoc """
  The result of `fetch_job/1`.

    * `:job`: the job as a `t:job_map/0`.
    * `:history`: the job's history events, oldest first. Each event is a map with
      the keys `:id`, `:job_id`, `:event`, `:from_state`, `:to_state`, `:metadata`
      and `:inserted_at`.

  Example: `%{job: %{attempt: 0, state: :available}, history: []}` (job map shortened).
  """
  @type fetch_result :: %{history: [map()], job: job_map()}

  @typedoc """
  Job counts grouped by dashboard tab, as in `t:queue_row/0`.

  All keys are always present. `:failed` counts jobs in `:failed` and `:dead`.

  Example: `%{available: 2, executing: 1, completed: 10, retryable: 0, cancelled: 0, failed: 1, discarded: 0}`.
  """
  @type ui_counts :: %{
          available: non_neg_integer(),
          executing: non_neg_integer(),
          completed: non_neg_integer(),
          retryable: non_neg_integer(),
          cancelled: non_neg_integer(),
          failed: non_neg_integer(),
          discarded: non_neg_integer()
        }

  @typedoc """
  A row of `queue_summary/1`.

    * `:queue`: the queue name.
    * `:paused`: `true` when the queue is paused on this node.
    * `:counts`: jobs per state. States with no jobs are absent.
    * `:ui_counts`: jobs per tab, see `t:ui_counts/0`.
    * `:executing`: `:claimed` + `:running` + `:waiting_for_children`.
    * `:failed`: `:failed` + `:dead`.
    * `:total`: all jobs in the queue.

  Example:

      %{
        queue: :default,
        paused: false,
        counts: %{available: 2, completed: 10},
        ui_counts: %{available: 2, executing: 0, completed: 10, retryable: 0,
                     cancelled: 0, failed: 0, discarded: 0},
        executing: 0,
        failed: 0,
        total: 12
      }
  """
  @type queue_row :: %{
          queue: atom(),
          paused: boolean(),
          counts: %{atom() => non_neg_integer()},
          ui_counts: ui_counts(),
          executing: non_neg_integer(),
          failed: non_neg_integer(),
          total: non_neg_integer()
        }

  @typedoc """
  A job row of `list_jobs/1`.

    * `:id`: the job id.
    * `:state`: the job state.
    * `:queue`: the queue name.
    * `:worker`: the worker module.
    * `:attempts`: attempts made so far.
    * `:max_attempts`: attempt limit.
    * `:attempts_label`: `"attempts/max_attempts"`, for example `"1/3"`.
    * `:timestamp`: `:completed_at`, or `:inserted_at` when the job has not completed.
    * `:error_count`: number of recorded errors.
    * `:last_error`: the last error (`:last_error`, else `:error`), or `nil`.

  Example:

      %{id: "5b0c7f1e8a2d4c36b9e1f07a3d5c8e24", state: :retryable, queue: :default,
        worker: MyApp.FlakyWorker, attempts: 1, max_attempts: 3, attempts_label: "1/3",
        timestamp: ~U[2026-01-15 09:30:00Z], error_count: 1, last_error: ":timeout"}
  """
  @type job_row :: %{
          id: String.t(),
          state: atom(),
          queue: atom(),
          worker: module(),
          attempts: non_neg_integer(),
          max_attempts: pos_integer(),
          attempts_label: String.t(),
          timestamp: DateTime.t() | nil,
          error_count: non_neg_integer(),
          last_error: term()
        }

  @typedoc """
  A page of jobs from `list_jobs/1`.

    * `:jobs`: the rows of this page, see `t:job_row/0`.
    * `:total`: number of jobs that match the filter, across all pages.
    * `:limit`: the page size used.
    * `:offset`: the number of jobs skipped.

  Example: `%{jobs: [], total: 0, limit: 50, offset: 0}`.
  """
  @type job_page :: %{
          jobs: [job_row()],
          total: non_neg_integer(),
          limit: non_neg_integer(),
          offset: non_neg_integer()
        }

  @typedoc """
  The result of a bulk control function.

    * `:succeeded`: number of jobs the action applied to.
    * `:errors`: `{job_id, reason}` for each job the action failed on.

  Example: `%{succeeded: 2, errors: [{"5b0c7f1e8a2d4c36b9e1f07a3d5c8e24", {:invalid_state, :completed}}]}`.
  """
  @type bulk_result :: %{
          succeeded: non_neg_integer(),
          errors: [{String.t(), term()}]
        }

  @typedoc """
  The result of `purge_jobs/1`.

    * `:purged`: number of jobs deleted.
    * `:errors`: `{job_id, reason}` for each job that could not be deleted.

  Example: `%{purged: 3, errors: []}`.
  """
  @type purge_result :: %{purged: non_neg_integer(), errors: [{String.t(), term()}]}

  @default_limit 50
  @default_offset 0

  @state_tab_order [
    :available,
    :executing,
    :retryable,
    :completed,
    :cancelled,
    :dead,
    :discarded
  ]

  @state_tabs %{
    available: [:scheduled, :available],
    executing: [:claimed, :running, :waiting_for_children],
    retryable: [:retryable],
    completed: [:completed],
    cancelled: [:cancelled],
    dead: [:failed, :dead],
    discarded: [:discarded]
  }

  # Per-state dashboard actions (UI enable/disable). Does not include force-kill of :running.
  @actions %{
    scheduled: [:cancel, :discard],
    available: [:cancel, :discard],
    claimed: [:cancel, :discard],
    running: [],
    waiting_for_children: [],
    retryable: [:cancel, :retry, :discard],
    completed: [:rerun, :purge],
    cancelled: [:purge],
    failed: [:retry, :rerun, :discard],
    dead: [:retry, :rerun, :discard],
    discarded: [:purge]
  }

  @doc """
  Returns one summary row per queue, for a dashboard table.

  The list contains every queue in `config :kathikon, :queues` and every queue
  that has at least one job in storage, sorted by name. It builds on
  `Kathikon.Report.queue_summary/1` and adds `:ui_counts`, `:executing`,
  `:failed` and `:total`.

  Counts come from `Kathikon.Report.queue_summary/1`, which covers configured
  queues only. A queue that is not configured is listed with empty `:counts`,
  zero `:ui_counts` and `:total` of `0`, even when it holds jobs.

  ## Arguments

    * `opts` - passed to `Kathikon.Report.queue_summary/1`, which ignores it.

  ## Returns

    * `{:ok, rows}` - a list of `t:queue_row/0`.
    * `{:error, reason}` - the storage backend failed to list jobs.

  ## Examples

      iex> {:ok, _job} = Kathikon.insert(MyApp.EmailWorker, %{}, queue: :priority)
      iex> {:ok, _job} = Kathikon.insert(MyApp.EmailWorker, %{}, queue: :emails)
      iex> {:ok, rows} = Kathikon.Dashboard.queue_summary()
      iex> Enum.map(rows, & &1.queue)
      [:default, :emails, :integration, :priority]
      iex> priority = Enum.find(rows, &(&1.queue == :priority))
      iex> {priority.counts, priority.total, priority.ui_counts.available}
      {%{available: 1}, 1, 1}
  """
  @spec queue_summary(keyword()) :: {:ok, [queue_row()]} | {:error, term()}
  def queue_summary(opts \\ []) do
    with {:ok, base} <- Report.queue_summary(opts),
         {:ok, jobs} <- Storage.list_jobs([]) do
      base_by_queue = Map.new(base, &{&1.queue, &1})
      queues = all_queue_names(jobs)

      summaries =
        Enum.map(queues, fn queue ->
          row =
            Map.get(base_by_queue, queue, %{
              queue: queue,
              paused: QueueControl.paused?(queue),
              counts: %{}
            })

          counts = row.counts

          %{
            queue: queue,
            paused: QueueControl.paused?(queue),
            counts: counts,
            ui_counts: ui_counts(counts),
            executing: in_flight(counts) + Map.get(counts, :waiting_for_children, 0),
            failed: failed_count(counts),
            total: Enum.sum(Map.values(counts))
          }
        end)

      {:ok, summaries}
    end
  end

  @doc """
  Lists jobs with optional queue, state and paging filters.

  ## Options

    * `:queue` - only jobs of this queue (`atom()`). Default: all queues.
    * `:states` - a list of job states, or one state atom. Default: all states.
    * `:tab` - a `t:state_tab/0`. It selects the states of that tab through
      `states_for_tab/1`. `:states` takes precedence when both are given.
      An unknown tab or an empty `:states` list applies no state filter.
    * `:limit` - page size, a non-negative integer. Default `50`.
    * `:offset` - number of jobs to skip, a non-negative integer. Default `0`.
    * `:order` - `:newest` (default) or `:oldest`, by insertion time.

  ## Returns

    * `{:ok, page}` - a `t:job_page/0`.
    * `{:error, reason}` - the storage backend failed.

  ## Examples

      iex> {:ok, first} = Kathikon.insert(MyApp.EmailWorker, %{"n" => 1})
      iex> {:ok, second} = Kathikon.insert(MyApp.EmailWorker, %{"n" => 2})
      iex> {:ok, %{jobs: [newest], total: 2, limit: 1, offset: 0}} =
      ...>   Kathikon.Dashboard.list_jobs(limit: 1)
      iex> newest.id == second.id
      true
      iex> {:ok, %{jobs: [oldest]}} = Kathikon.Dashboard.list_jobs(limit: 1, order: :oldest)
      iex> oldest.id == first.id
      true
      iex> {:ok, %{jobs: [], total: 2, offset: 2}} = Kathikon.Dashboard.list_jobs(offset: 2)
      iex> {:ok, %{total: 0}} = Kathikon.Dashboard.list_jobs(tab: :completed)
      iex> {:ok, %{total: 2}} = Kathikon.Dashboard.list_jobs(queue: :default, states: :available)
  """
  @spec list_jobs(keyword()) :: {:ok, job_page()} | {:error, term()}
  def list_jobs(opts \\ []) do
    limit = Keyword.get(opts, :limit, @default_limit)
    offset = Keyword.get(opts, :offset, @default_offset)
    order = Keyword.get(opts, :order, :newest)
    states = resolve_states(opts)

    page_opts =
      []
      |> maybe_put(:queue, Keyword.get(opts, :queue))
      |> maybe_put(:states, if(states == [], do: nil, else: states))
      |> Keyword.put(:limit, limit)
      |> Keyword.put(:offset, offset)
      |> Keyword.put(:order, order)

    with {:ok, %{jobs: jobs, total: total}} <- Storage.list_jobs_page(page_opts) do
      {:ok,
       %{
         jobs: Enum.map(jobs, &job_row/1),
         total: total,
         limit: limit,
         offset: offset
       }}
    end
  end

  @doc """
  Fetches a job and its history, for a detail view.

  ## Arguments

    * `job_id` - the job id (`t:String.t/0`).

  ## Returns

    * `{:ok, result}` - a `t:fetch_result/0`. The job is a plain map from
      `Kathikon.Job.to_map/1`. History events are ordered by insertion time.
    * `{:error, :not_found}` - no job has this id.
    * `{:error, reason}` - the storage backend failed.

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.EmailWorker, %{"to" => "a@example.com"})
      iex> {:ok, %{job: detail, history: _events}} = Kathikon.Dashboard.fetch_job(job.id)
      iex> {detail.id == job.id, detail.state, detail.args}
      {true, :available, %{"to" => "a@example.com"}}
      iex> Kathikon.Dashboard.fetch_job("missing")
      {:error, :not_found}
  """
  @spec fetch_job(String.t()) :: {:ok, fetch_result()} | {:error, term()}
  def fetch_job(job_id) when is_binary(job_id) do
    with {:ok, job} <- Kathikon.fetch(job_id),
         {:ok, history} <- Kathikon.history(job_id) do
      {:ok, %{job: Job.to_map(job), history: history}}
    end
  end

  @doc """
  Maps a dashboard tab to the job states it contains.

  ## Arguments

    * `tab` - a `t:state_tab/0`.

  ## Returns

  A list of job states. An unknown tab gives `[]`.

  ## Examples

      iex> Kathikon.Dashboard.states_for_tab(:available)
      [:scheduled, :available]
      iex> Kathikon.Dashboard.states_for_tab(:dead)
      [:failed, :dead]
      iex> Kathikon.Dashboard.states_for_tab(:unknown)
      []
  """
  @spec states_for_tab(atom()) :: [atom()]
  def states_for_tab(tab) when is_atom(tab) do
    Map.get(@state_tabs, tab, [])
  end

  @doc """
  Returns the dashboard tab names in the order a UI shows them.

  ## Examples

      iex> Kathikon.Dashboard.state_tabs()
      [:available, :executing, :retryable, :completed, :cancelled, :dead, :discarded]
  """
  @spec state_tabs() :: [state_tab(), ...]
  def state_tabs, do: @state_tab_order

  @doc """
  Returns the actions a dashboard enables for a job in `state`.

  The actions are `t:action/0` values. A job in `:running` or
  `:waiting_for_children` has none: a running job cannot be cancelled or
  discarded from the dashboard.

  The list says which buttons a UI shows. It does not promise that the
  action succeeds: see `retry_job/2` and `discard_job/2` for the states in
  which the storage state machine rejects them.

  ## Arguments

    * `state` - a job state (`atom()`).

  ## Returns

  A list of actions. An unknown state gives `[]`.

  ## Examples

      iex> Kathikon.Dashboard.actions_for_state(:retryable)
      [:cancel, :retry, :discard]
      iex> Kathikon.Dashboard.actions_for_state(:completed)
      [:rerun, :purge]
      iex> Kathikon.Dashboard.actions_for_state(:running)
      []
      iex> Kathikon.Dashboard.actions_for_state(:unknown)
      []
  """
  @spec actions_for_state(atom()) :: [action()]
  def actions_for_state(state) when is_atom(state) do
    Map.get(@actions, state, [])
  end

  @doc """
  Sends a tick to the scheduler promoter on the local node.

  The promoter moves `:scheduled` jobs whose time has come to `:available`.
  The tick is asynchronous: the function returns before the promotion runs.

  ## Returns

  `:ok`.

  ## Raises

  `ArgumentError` when the promoter process is not running (the application is stopped).

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.DigestWorker, %{}, schedule_in: 3600)
      iex> Kathikon.Dashboard.promote_now()
      :ok
      iex> _ = :sys.get_state(Kathikon.Scheduler.Promoter)
      iex> {:ok, still_scheduled} = Kathikon.fetch(job.id)
      iex> still_scheduled.state
      :scheduled
  """
  @spec promote_now() :: :ok
  def promote_now do
    send(Kathikon.Scheduler.Promoter, :tick)
    :ok
  end

  @doc """
  Pauses every known queue.

  The known queues are the configured queues and every queue that has jobs in
  storage. A paused queue stops claiming new jobs. Jobs already running continue.

  ## Returns

  `:ok`.

  ## Examples

      iex> Kathikon.Dashboard.pause_all()
      :ok
      iex> Kathikon.Dashboard.queue_status(:integration).paused
      true
  """
  @spec pause_all() :: :ok
  def pause_all do
    Enum.each(all_known_queues(), &Kathikon.pause_queue/1)
    :ok
  end

  @doc """
  Resumes every known queue.

  The known queues are the configured queues and every queue that has jobs in storage.

  ## Returns

  `:ok`.

  ## Examples

      iex> Kathikon.Dashboard.resume_all()
      :ok
      iex> Kathikon.Dashboard.queue_status(:integration).paused
      false
  """
  @spec resume_all() :: :ok
  def resume_all do
    Enum.each(all_known_queues(), &Kathikon.resume_queue/1)
    :ok
  end

  @doc """
  Pauses one queue. It stops claiming new jobs. Running jobs continue.

  Delegates to `Kathikon.pause_queue/1`.

  ## Arguments

    * `queue` - the queue name (`atom()`).

  ## Returns

  `:ok`.

  ## Examples

      iex> Kathikon.Dashboard.pause_queue(:integration)
      :ok
      iex> Kathikon.Dashboard.queue_status(:integration)
      %{queue: :integration, paused: true}
  """
  @spec pause_queue(atom()) :: :ok
  def pause_queue(queue) when is_atom(queue), do: Kathikon.pause_queue(queue)

  @doc """
  Resumes one paused queue.

  Delegates to `Kathikon.resume_queue/1`.

  ## Arguments

    * `queue` - the queue name (`atom()`).

  ## Returns

  `:ok`, also when the queue was not paused.

  ## Examples

      iex> Kathikon.Dashboard.resume_queue(:integration)
      :ok
      iex> Kathikon.Dashboard.queue_status(:integration)
      %{queue: :integration, paused: false}
  """
  @spec resume_queue(atom()) :: :ok
  def resume_queue(queue) when is_atom(queue), do: Kathikon.resume_queue(queue)

  @doc """
  Returns the pause status of one queue.

  Delegates to `Kathikon.queue_status/1`.

  ## Arguments

    * `queue` - the queue name (`atom()`). A queue that does not exist reports `paused: false`.

  ## Returns

  A map `%{queue: queue, paused: boolean}`.

  ## Examples

      iex> Kathikon.Dashboard.queue_status(:default)
      %{queue: :default, paused: true}
      iex> Kathikon.Dashboard.queue_status(:no_such_queue)
      %{queue: :no_such_queue, paused: false}
  """
  @spec queue_status(atom()) :: %{queue: atom(), paused: boolean()}
  def queue_status(queue) when is_atom(queue), do: Kathikon.queue_status(queue)

  @doc """
  Cancels one job that has not started running.

  Delegates to `Kathikon.cancel/2`.

  ## Arguments

    * `job_id` - the job id (`t:String.t/0`).
    * `reason` - a term recorded with the cancellation. Default `nil`.

  ## Returns

    * `{:ok, job}` - the job, now `:cancelled`. Works for `:scheduled`, `:available` and `:claimed` jobs.
    * `{:error, :not_found}` - no job has this id.
    * `{:error, :executing}` - the job is `:running`.
    * `{:error, {:invalid_state, state}}` - the job is `:completed`, `:cancelled`,
      `:discarded` or `:dead`, or in `:waiting_for_children`.
    * `{:error, {:invalid_transition, :retryable, :cancelled}}` - the job is `:retryable`.
      The state machine does not allow this transition, although `actions_for_state/1`
      lists `:cancel` for that state.

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.EmailWorker, %{})
      iex> {:ok, cancelled} = Kathikon.Dashboard.cancel_job(job.id, :no_longer_needed)
      iex> cancelled.state
      :cancelled
      iex> Kathikon.Dashboard.cancel_job(job.id)
      {:error, {:invalid_state, :cancelled}}
      iex> Kathikon.Dashboard.cancel_job("missing")
      {:error, :not_found}
  """
  @spec cancel_job(String.t(), term()) :: {:ok, Job.t()} | {:error, term()}
  def cancel_job(job_id, reason \\ nil), do: Kathikon.cancel(job_id, reason)

  @doc """
  Retries one job in place: the same job id returns to `:available`.

  Delegates to `Kathikon.retry/2`.

  ## Arguments

    * `job_id` - the job id (`t:String.t/0`).
    * `opts` - options, below.

  ## Options

    * `:in` - seconds to wait before the job becomes available again. Default `0`,
      which makes the job `:available` at once. A positive value makes it `:scheduled`.

  ## Returns

    * `{:ok, job}` - the job, now `:available` (or `:scheduled`). Works for `:retryable` jobs.
    * `{:error, :not_found}` - no job has this id.
    * `{:error, {:invalid_state, state}}` - the job is in a state other than
      `:retryable`, `:failed` or `:dead`.
    * `{:error, {:invalid_transition, state, :available}}` - the job is `:failed` or
      `:dead`. The state machine does not allow these jobs to return to `:available`
      (`actions_for_state/1` lists `:retry` for them). Use `rerun_job/2` for a dead job.

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.FlakyWorker, %{}, max_attempts: 3)
      iex> {:ok, _running} = Kathikon.claim(job.id)
      iex> {:ok, retryable} = Kathikon.Storage.fail_job(job.id, :timeout, %{attempt: 1})
      iex> retryable.state
      :retryable
      iex> {:ok, retried} = Kathikon.Dashboard.retry_job(job.id, in: 60)
      iex> retried.state
      :scheduled
      iex> Kathikon.Dashboard.retry_job(job.id)
      {:error, {:invalid_state, :scheduled}}
  """
  @spec retry_job(String.t(), keyword()) :: {:ok, Job.t()} | {:error, term()}
  def retry_job(job_id, opts \\ []), do: Kathikon.retry(job_id, opts)

  @doc """
  Creates a new job that repeats a finished job. The original is unchanged.

  Delegates to `Kathikon.rerun/2`. The new job copies the worker and args of
  the original, and records `:rerun_of` and `:original_job_id`.

  ## Arguments

    * `job_id` - the id of the job to repeat (`t:String.t/0`). Any state is accepted.
    * `opts` - options passed to `Kathikon.insert/3` (for example `:queue`,
      `:priority`, `:max_attempts`, `:schedule_in`). The queue defaults to the original's queue.

  ## Returns

    * `{:ok, job}` - the new job.
    * `{:error, :not_found}` - no job has this id.
    * `{:error, reason}` - the insert failed.

  ## Examples

      iex> {:ok, original} = Kathikon.insert(MyApp.EmailWorker, %{"to" => "a@example.com"})
      iex> {:ok, rerun} = Kathikon.Dashboard.rerun_job(original.id, priority: 5)
      iex> {rerun.id == original.id, rerun.rerun_of == original.id, rerun.priority}
      {false, true, 5}
      iex> Kathikon.Dashboard.rerun_job("missing")
      {:error, :not_found}
  """
  @spec rerun_job(String.t(), keyword()) :: {:ok, Job.t()} | {:error, term()}
  def rerun_job(job_id, opts \\ []), do: Kathikon.rerun(job_id, opts)

  @doc """
  Discards one job so it does not run again.

  A discarded job is terminal. A `:dead` job is passed to `Kathikon.discard_dead/2`
  and every other discardable state to the storage backend.

  ## Arguments

    * `job_id` - the job id (`t:String.t/0`).
    * `reason` - a term recorded with the discard. Default `nil`, recorded as `:dashboard_discard`.

  ## Returns

    * `{:ok, job}` - the job, now `:discarded`. This works for a job in `:dead` or
      `:failed`.
    * `{:error, :not_found}` - no job has this id.
    * `{:error, {:invalid_state, state}}` - the job is `:running`, `:waiting_for_children`,
      `:completed`, `:cancelled` or `:discarded`.
    * `{:error, {:invalid_transition, state, :discarded}}` - the job is `:scheduled`,
      `:available`, `:claimed` or `:retryable`. The state machine does not allow these
      transitions, although `actions_for_state/1` lists `:discard` for those states.
      Use `cancel_job/2` for `:scheduled`, `:available` and `:claimed` jobs.

  ## Examples

  A `:failed` job comes from an external runner that writes the state itself:

      iex> failed =
      ...>   MyApp.EmailWorker
      ...>   |> Kathikon.Job.build(%{}, queue: :default)
      ...>   |> Map.put(:state, :failed)
      iex> {:ok, _stored} = Kathikon.Storage.insert(failed)
      iex> {:ok, discarded} = Kathikon.Dashboard.discard_job(failed.id)
      iex> discarded.state
      :discarded
      iex> Kathikon.Dashboard.discard_job(failed.id)
      {:error, {:invalid_state, :discarded}}
      iex> {:ok, available} = Kathikon.insert(MyApp.EmailWorker, %{})
      iex> Kathikon.Dashboard.discard_job(available.id)
      {:error, {:invalid_transition, :available, :discarded}}
      iex> Kathikon.Dashboard.discard_job("missing")
      {:error, :not_found}
  """
  @spec discard_job(String.t(), term()) :: {:ok, Job.t()} | {:error, term()}
  def discard_job(job_id, reason \\ nil) do
    with {:ok, job} <- Kathikon.fetch(job_id) do
      reason = reason || :dashboard_discard

      case job.state do
        :dead ->
          Kathikon.discard_dead(job_id, reason)

        state when state in [:failed, :retryable, :available, :scheduled, :claimed] ->
          Storage.discard_job(job_id, reason, %{})

        _ ->
          {:error, {:invalid_state, job.state}}
      end
    end
  end

  @doc """
  Cancels every job in a cancellable state.

  The states are `:scheduled`, `:available`, `:retryable` and `:claimed`.
  `:running` jobs are not touched. `:retryable` jobs are matched but the state
  machine rejects their cancellation, so each one appears in `errors` with
  `{:invalid_transition, :retryable, :cancelled}`.

  ## Options

    * `:queue` - only jobs of this queue (`atom()`). Default: all queues.

  The `:states` option is ignored: the cancellable states are fixed.

  ## Returns

    * `{:ok, result}` - a `t:bulk_result/0`.
    * `{:error, reason}` - the storage backend failed to list jobs.

  ## Examples

      iex> {:ok, _a} = Kathikon.insert(MyApp.EmailWorker, %{})
      iex> {:ok, _b} = Kathikon.insert(MyApp.EmailWorker, %{}, queue: :priority)
      iex> Kathikon.Dashboard.cancel_jobs(queue: :priority)
      {:ok, %{succeeded: 1, errors: []}}
      iex> Kathikon.Dashboard.cancel_jobs()
      {:ok, %{succeeded: 1, errors: []}}
  """
  @spec cancel_jobs(keyword()) :: {:ok, bulk_result()} | {:error, term()}
  def cancel_jobs(opts \\ []) do
    cancellable = [:scheduled, :available, :retryable, :claimed]

    with {:ok, jobs} <- matching_jobs(Keyword.put(opts, :states, cancellable)) do
      bulk_map(jobs, &Kathikon.cancel(&1.id))
    end
  end

  @doc """
  Retries every job in `:retryable`, `:failed` or `:dead` state, in place.

  Each match is retried as in `retry_job/2`. `:failed` and `:dead` jobs are
  rejected by the state machine, so each one appears in `errors` with
  `{:invalid_transition, state, :available}`. Use `rerun_jobs/1` for dead jobs.

  ## Options

    * `:queue` - only jobs of this queue (`atom()`). Default: all queues.
    * `:states` - the states to match, a list of job states.
      Default `[:retryable, :failed, :dead]`.

  ## Returns

    * `{:ok, result}` - a `t:bulk_result/0`.
    * `{:error, reason}` - the storage backend failed to list jobs.

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.FlakyWorker, %{}, max_attempts: 3)
      iex> {:ok, _running} = Kathikon.claim(job.id)
      iex> {:ok, _retryable} = Kathikon.Storage.fail_job(job.id, :timeout, %{attempt: 1})
      iex> Kathikon.Dashboard.retry_jobs(queue: :default)
      {:ok, %{succeeded: 1, errors: []}}
      iex> Kathikon.Dashboard.retry_jobs()
      {:ok, %{succeeded: 0, errors: []}}
  """
  @spec retry_jobs(keyword()) :: {:ok, bulk_result()} | {:error, term()}
  def retry_jobs(opts \\ []) do
    states = Keyword.get(opts, :states, [:retryable, :failed, :dead])

    with {:ok, jobs} <- matching_jobs(Keyword.put(opts, :states, states)) do
      bulk_map(jobs, &Kathikon.retry(&1.id))
    end
  end

  @doc """
  Creates a linked rerun of every job in `:dead` or `:failed` state.

  Each match is rerun as in `rerun_job/2`. The originals stay dead, so a second
  call creates another rerun for each of them.

  ## Options

    * `:queue` - only jobs of this queue (`atom()`). Default: all queues.
    * `:states` - the states to match, a list of job states. Default `[:dead, :failed]`.

  ## Returns

    * `{:ok, result}` - a `t:bulk_result/0`.
    * `{:error, reason}` - the storage backend failed to list jobs.

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.FlakyWorker, %{}, max_attempts: 1)
      iex> {:ok, _running} = Kathikon.claim(job.id)
      iex> {:ok, dead} = Kathikon.Storage.fail_job(job.id, :timeout, %{attempt: 1})
      iex> dead.state
      :dead
      iex> Kathikon.Dashboard.rerun_jobs()
      {:ok, %{succeeded: 1, errors: []}}
      iex> {:ok, %{total: 1}} = Kathikon.Dashboard.list_jobs(states: [:available])
  """
  @spec rerun_jobs(keyword()) :: {:ok, bulk_result()} | {:error, term()}
  def rerun_jobs(opts \\ []) do
    states = Keyword.get(opts, :states, [:dead, :failed])

    with {:ok, jobs} <- matching_jobs(Keyword.put(opts, :states, states)) do
      bulk_map(jobs, &Kathikon.rerun(&1.id))
    end
  end

  @doc """
  Deletes the jobs that match the filters from storage.

  A deleted job cannot be recovered. Any state can be named in `:states`,
  including states of jobs that have not run.

  ## Options

    * `:queue` - only jobs of this queue (`atom()`). Default: all queues.
    * `:states` - the states to match, a list of job states. Default
      `[:completed, :cancelled, :discarded]`. An empty list matches every state.
    * `:older_than` - a `t:DateTime.t/0`. Only jobs whose timestamp is earlier are
      deleted. The timestamp is `:completed_at`, or `:inserted_at` for a job that has
      no `:completed_at`. Default `nil`: no age limit.

  ## Returns

    * `{:ok, result}` - a `t:purge_result/0`.
    * `{:error, reason}` - the storage backend failed to list jobs.

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.ReportWorker, %{})
      iex> {:ok, _running} = Kathikon.claim(job.id)
      iex> {:ok, _done} = Kathikon.Storage.complete_job(job.id, :ok, %{attempt: 1})
      iex> hour_ago = DateTime.add(DateTime.utc_now(), -3600, :second)
      iex> Kathikon.Dashboard.purge_jobs(older_than: hour_ago)
      {:ok, %{purged: 0, errors: []}}
      iex> Kathikon.Dashboard.purge_jobs(queue: :default)
      {:ok, %{purged: 1, errors: []}}
      iex> Kathikon.fetch(job.id)
      {:error, :not_found}
  """
  @spec purge_jobs(keyword()) :: {:ok, purge_result()} | {:error, term()}
  def purge_jobs(opts \\ []) do
    states = Keyword.get(opts, :states, [:completed, :cancelled, :discarded])
    older_than = Keyword.get(opts, :older_than)

    with {:ok, jobs} <- matching_jobs(Keyword.put(opts, :states, states)) do
      {purged, errors} = purge_matching_jobs(jobs, older_than)
      {:ok, %{purged: purged, errors: errors}}
    end
  end

  @doc """
  Discards every job in `:failed`, `:dead` or `:retryable` state.

  Each match is discarded as in `discard_job/2`. The state machine rejects
  `:retryable` jobs, so each one appears in `errors`.

  ## Options

    * `:queue` - only jobs of this queue (`atom()`). Default: all queues.
    * `:states` - the states to match, a list of job states.
      Default `[:failed, :dead, :retryable]`.

  ## Returns

    * `{:ok, result}` - a `t:bulk_result/0`.
    * `{:error, reason}` - the storage backend failed to list jobs.

  ## Examples

      iex> failed = Kathikon.Job.build(MyApp.EmailWorker, %{}, queue: :default)
      iex> {:ok, _stored} = Kathikon.Storage.insert(%{failed | state: :failed})
      iex> Kathikon.Dashboard.discard_jobs(states: [:failed])
      {:ok, %{succeeded: 1, errors: []}}
      iex> Kathikon.Dashboard.discard_jobs()
      {:ok, %{succeeded: 0, errors: []}}
  """
  @spec discard_jobs(keyword()) :: {:ok, bulk_result()} | {:error, term()}
  def discard_jobs(opts \\ []) do
    states = Keyword.get(opts, :states, [:failed, :dead, :retryable])

    with {:ok, jobs} <- matching_jobs(Keyword.put(opts, :states, states)) do
      bulk_map(jobs, &discard_job(&1.id))
    end
  end

  @doc """
  Sends a tick to the pruner on the local node.

  The pruner deletes `:completed`, `:cancelled` and `:discarded` jobs older
  than the configured `:retention_period`. The tick is asynchronous: the
  function returns before the pruning runs.

  ## Returns

  `:ok`.

  ## Raises

  `ArgumentError` when the pruner process is not running (the application is stopped).

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.EmailWorker, %{})
      iex> Kathikon.Dashboard.prune_now()
      :ok
      iex> _ = :sys.get_state(Kathikon.Pruner)
      iex> {:ok, still_there} = Kathikon.fetch(job.id)
      iex> still_there.state
      :available
  """
  @spec prune_now() :: :ok
  def prune_now do
    send(Kathikon.Pruner, :tick)
    :ok
  end

  defp maybe_put(opts, _key, nil), do: opts
  defp maybe_put(opts, key, value), do: Keyword.put(opts, key, value)

  defp list_jobs_storage_opts(opts) do
    case Keyword.get(opts, :queue) do
      nil -> []
      queue -> [queue: queue]
    end
  end

  defp resolve_states(opts) do
    cond do
      states = Keyword.get(opts, :states) ->
        List.wrap(states)

      tab = Keyword.get(opts, :tab) ->
        states_for_tab(tab)

      true ->
        []
    end
  end

  defp filter_states(jobs, []), do: jobs

  defp filter_states(jobs, states) do
    Enum.filter(jobs, &(&1.state in states))
  end

  defp purge_matching_jobs(jobs, older_than) do
    jobs
    |> Enum.filter(&purgeable?(&1, older_than))
    |> Enum.reduce({0, []}, &accumulate_purge/2)
    |> then(fn {purged, errors} -> {purged, Enum.reverse(errors)} end)
  end

  defp accumulate_purge(job, {count, err_list}) do
    case delete_job(job.id) do
      :ok -> {count + 1, err_list}
      {:error, reason} -> {count, [{job.id, reason} | err_list]}
    end
  end

  # A backend that returns anything but `:ok` or `{:error, reason}` is reported as an error.
  @dialyzer {:no_match, delete_job: 1}
  defp delete_job(job_id) do
    case Storage.delete(job_id) do
      :ok -> :ok
      {:error, _} = err -> err
      other -> {:error, other}
    end
  end

  defp job_row(%Job{} = job) do
    %{
      id: job.id,
      state: job.state,
      queue: job.queue,
      worker: job.worker,
      attempts: job.attempts,
      max_attempts: job.max_attempts,
      attempts_label: "#{job.attempts}/#{job.max_attempts}",
      timestamp: job_timestamp(job),
      error_count: length(job.errors),
      last_error: job.last_error || job.error
    }
  end

  defp job_timestamp(job) do
    job.completed_at || job.inserted_at
  end

  defp matching_jobs(opts) do
    with {:ok, jobs} <- Storage.list_jobs(list_jobs_storage_opts(opts)) do
      states = resolve_states(opts)
      {:ok, filter_states(jobs, states)}
    end
  end

  defp bulk_map(jobs, fun) do
    {succeeded, errors} =
      Enum.reduce(jobs, {0, []}, fn job, {count, err_list} ->
        case fun.(job) do
          {:ok, _} -> {count + 1, err_list}
          {:error, reason} -> {count, [{job.id, reason} | err_list]}
        end
      end)

    {:ok, %{succeeded: succeeded, errors: Enum.reverse(errors)}}
  end

  defp purgeable?(_job, nil), do: true

  defp purgeable?(job, %DateTime{} = older_than) do
    case job_timestamp(job) do
      %DateTime{} = at -> DateTime.compare(at, older_than) == :lt
      _ -> false
    end
  end

  defp all_queue_names(jobs) do
    stored = Enum.map(jobs, & &1.queue)

    (all_configured_queues() ++ stored)
    |> Enum.uniq()
    |> Enum.sort()
  end

  defp all_known_queues do
    case Storage.list_jobs([]) do
      {:ok, jobs} -> all_queue_names(jobs)
      {:error, _} -> all_configured_queues()
    end
  end

  defp all_configured_queues, do: Config.queue_names()

  defp in_flight(counts) do
    Map.get(counts, :running, 0) + Map.get(counts, :claimed, 0)
  end

  defp failed_count(counts) do
    Map.get(counts, :failed, 0) + Map.get(counts, :dead, 0)
  end

  defp ui_counts(counts) do
    %{
      available: Map.get(counts, :available, 0) + Map.get(counts, :scheduled, 0),
      executing: in_flight(counts) + Map.get(counts, :waiting_for_children, 0),
      completed: Map.get(counts, :completed, 0),
      retryable: Map.get(counts, :retryable, 0),
      cancelled: Map.get(counts, :cancelled, 0),
      failed: failed_count(counts),
      discarded: Map.get(counts, :discarded, 0)
    }
  end
end
