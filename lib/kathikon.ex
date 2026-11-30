defmodule Kathikon do
  @moduledoc """
  A durable job queue for the BEAM.

  Kathikon stores jobs in a database (Mnesia by default, PostgreSQL, MySQL or SQLite through
  `Kathikon.Storage.Ecto`), runs them on the node that claims them, and records
  every state change in a history. This module is the public API: enqueue
  (`insert/3`, `insert_many/2`, `schedule/3`), inspect (`fetch/1`, `status/1`,
  `history/1`, `result/1`, `errors/1`, `all/0`), control (`cancel/2`, `retry/2`,
  `rerun/2`, `claim/2`), manage queues (`pause_queue/1`, `resume_queue/1`,
  `start_queue/1`) and handle dead-letter jobs (`dead_jobs/1`, `retry_dead/2`,
  `discard_dead/2`).

  ## Concepts

    * A **worker** is a module that implements `Kathikon.Worker`. Its `perform/1`
      receives a `Kathikon.Job` struct and returns the outcome.
    * A **job** is one durable unit of work: a worker, a map of `args`, a queue,
      a priority and a state. See `Kathikon.Job` for the fields and the states.
    * A **queue** is a name. Each queue has one dispatcher that polls storage,
      claims available jobs atomically (highest priority first, then oldest) and
      runs up to the queue's `:concurrency` of them at a time. Queues are
      configured with `config :kathikon, queues: [...]`. A queue that is not
      configured starts with a concurrency of 10 the first time a job is
      inserted into it.
    * **Retries.** When `perform/1` fails, the job becomes `:retryable` and runs
      again after a backoff (see `Kathikon.Job.backoff_seconds/1`). When the job
      has used `:max_attempts` attempts, it moves to the dead-letter state
      `:dead`.
    * **Uniqueness.** A worker or an insert can ask for duplicate jobs to
      coalesce into one job (see `insert/3`).

  ## Running Kathikon

  The `:kathikon` application starts Kathikon together with your application.
  Two settings, both read through `Kathikon.Config`, change that:

    * `config :kathikon, autostart: false` starts nothing at boot. Add `Kathikon`
      to your own supervision tree (see `child_spec/1`) after the processes the
      storage backend needs, such as an Ecto repo.
    * `config :kathikon, dispatch: false` makes the node enqueue only: `insert/3`
      writes the job but starts no dispatcher, so another node that shares the
      storage must run it. Use it with a shared backend such as
      `Kathikon.Storage.Ecto`. Mnesia tables belong to one node, so no other node
      would see the job.

  Telemetry events are listed in `Kathikon.Telemetry`.

  ## Examples

  Enqueue a job and read its status:

      iex> {:ok, job} = Kathikon.insert(MyApp.WelcomeEmailWorker, %{"to" => "ada@example.com"})
      iex> job.state
      :available
      iex> {:ok, status} = Kathikon.status(job.id)
      iex> {status.state, status.history_count}
      {:available, 1}

  Schedule a job for later:

      iex> {:ok, job_id} = Kathikon.schedule(MyApp.DigestWorker, %{}, in: 3600)
      iex> {:ok, job} = Kathikon.fetch(job_id)
      iex> job.state
      :scheduled

  The README and the guides under `docs/` cover batches, reporting, the
  dashboard (`Kathikon.Dashboard`, `Kathikon.LiveDashboard.Page`) and
  operations tooling (`mix kathikon.ops`).
  """

  require Logger

  alias Kathikon.{Job, Queue, QueueControl, Storage, Telemetry, Unique}

  @typedoc """
  The map `insert_many/2` returns inside `{:ok, result}`.

    * `:inserted` - number of ids returned. It counts specs that coalesced into an
      existing job, so `inserted - coalesced` is the number of new jobs.
    * `:coalesced` - number of specs that matched an existing unique job.
    * `:ids` - job ids, in input order, without the specs that failed. A coalesced
      spec contributes the id of the existing job, so an id can appear twice.
    * `:errors` - `{index, reason}` for each spec that failed, where `index` is the
      position of the spec in the input. The list is not sorted by index.

  Example:

      %{
        inserted: 2,
        coalesced: 0,
        ids: ["3f2a9c1e5b7d4e60a1c2d3e4f5061728", "9b8a7c6d5e4f30211203f4e5d6c7b8a9"],
        errors: [{2, {:already_exists, "job-1"}}]
      }
  """
  @type insert_many_result :: %{
          inserted: non_neg_integer(),
          coalesced: non_neg_integer(),
          ids: [String.t()],
          errors: [{non_neg_integer(), term()}]
        }

  @typedoc """
  The map `status/1` returns.

    * `:job` - the job as a map, as built by `Kathikon.Job.to_map/1`: every
      `Kathikon.Job` field plus `:attempt` (the same value as `:attempts`).
    * `:history_count` - number of history events recorded for the job.
    * `:state` - the job state, the same as `job.state`.

  Example (the `:job` map is shortened here):

      %{
        job: %{id: "3f2a9c1e5b7d4e60a1c2d3e4f5061728", state: :available, attempt: 0},
        history_count: 1,
        state: :available
      }
  """
  @type status :: %{
          job: %{optional(atom()) => term()},
          history_count: non_neg_integer(),
          state: Job.state()
        }

  @typedoc """
  One durable history event of a job.

    * `:id` - event id (16 hex characters).
    * `:job_id` - id of the job the event belongs to.
    * `:event` - what happened, for example `:inserted`, `:claimed`, `:started`,
      `:completed`, `:failed`, `:moved_to_dead`, `:deferred`, `:cancelled`,
      `:discarded`, `:retry_scheduled`, `:rerun_requested`.
    * `:from_state` - the state before the event, or `nil` for `:inserted`.
    * `:to_state` - the state after the event.
    * `:metadata` - event details, for example `%{reason: :user_requested}` for
      `:cancelled`.
    * `:inserted_at` - when the event was recorded (UTC).

  Example:

      %{
        id: "42bafb47ab9a0a38",
        job_id: "3f2a9c1e5b7d4e60a1c2d3e4f5061728",
        event: :cancelled,
        from_state: :scheduled,
        to_state: :cancelled,
        metadata: %{reason: :user_requested},
        inserted_at: ~U[2026-11-28 07:03:39.631750Z]
      }
  """
  @type history_event :: %{
          id: String.t(),
          job_id: String.t(),
          event: atom(),
          from_state: Job.state() | nil,
          to_state: Job.state(),
          metadata: map(),
          inserted_at: DateTime.t()
        }

  @doc """
  Returns the child spec that starts Kathikon under your own supervisor.

  The `:kathikon` application starts Kathikon for you by default. Use the child
  spec instead when the storage backend needs a process that your application
  starts, such as the Ecto repo behind `Kathikon.Storage.Ecto`. Set
  `config :kathikon, autostart: false` and list Kathikon after the repo:

      children = [
        MyApp.Repo,
        Kathikon
      ]

  The child is a supervisor with the id `Kathikon`. It sets up storage, then
  starts the registry, the queue supervisor, the queue pause state, the
  scheduler promoter, the pruner, the cron tick (unless
  `config :kathikon, cron_tick: false`) and a dispatcher for every configured
  queue.

  ## Arguments

    * `opts` - a keyword list. It is passed to the supervisor start function and
      is currently ignored.

  ## Examples

      iex> spec = Kathikon.child_spec([])
      iex> {spec.id, spec.type}
      {Kathikon, :supervisor}
      iex> spec.start
      {Kathikon.Runtime, :start_link, [[]]}
  """
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  defdelegate child_spec(opts), to: Kathikon.Runtime

  @doc """
  Inserts a job into the durable queue.

  Builds the job, stores it and, unless `config :kathikon, dispatch: false`,
  starts the dispatcher of the target queue if it is not running. Emits
  `[:kathikon, :job, :inserted]` when a row is written. When a unique insert
  coalesces into an existing job, no row is written and
  `[:kathikon, :job, :coalesced]` is emitted instead.

  On `Kathikon.Storage.Ecto`, an insert inside your repo's transaction joins it:
  the job is stored only if that transaction commits. The events above and the
  dispatcher start still happen at the insert, also when the transaction later
  rolls back. `{:error, :unique}` and `{:error, {:already_exists, id}}` leave the
  transaction usable; other storage errors roll it back. See "Enqueue in your own
  transaction" in `docs/guides/ecto-backend.md`.

  ## Arguments

    * `worker` - a module that implements `Kathikon.Worker`.
    * `args` - a map passed to `perform/1` as `job.args`. Keys that must
      survive storage unchanged should be strings.
    * `opts` - a keyword list, see below.

  ## Options

    * `:queue` - the queue name, an atom. Defaults to `:default`.
    * `:priority` - an integer. Jobs with a higher value are claimed first.
      Defaults to `0`.
    * `:max_attempts` - a positive integer. The job moves to `:dead` after this
      many failed attempts. Defaults to `config :kathikon, max_attempts: n`
      (20 when unset).
    * `:schedule_in` - seconds from now, an integer. The job starts as
      `:scheduled` and becomes `:available` when due, even for `0`. The scheduler
      promoter checks every `:scheduler_interval` milliseconds.
    * `:schedule_at` - a `DateTime`, or a `NaiveDateTime` read as wall-clock time
      in the configured timezone (`Kathikon.Config.timezone/0`). A time in the
      future starts the job as `:scheduled`. A time that is not in the future
      starts it as `:available`. When both `:schedule_at` and `:schedule_in` are
      given, `:schedule_at` wins.
    * `:result` - `:store` (default) keeps the value a worker returns in
      `{:ok, value}`, and `:discard` keeps `nil`. See `result/1`.
    * `:id` - the job id, a string. Defaults to a random 32-character hex string.
      Inserting an id that exists fails with `{:error, {:already_exists, id}}`.
    * `:parent_job_id`, `:batch_id` - ids that link the job to a parent job or a
      batch. `children/1` finds jobs by them. Batches set them for you.
    * `:rerun_of`, `:original_job_id` - ids that link the job to the job it
      repeats. `rerun/2` sets them for you.
    * `:unique` - a keyword list that makes the insert unique, or `false` to
      switch off the uniqueness a worker declares with
      `use Kathikon.Worker, unique: ...`. When `:unique` is a keyword list it
      is merged over the worker's setting, key by key. See below.

  ## Uniqueness

  A unique insert computes a fingerprint from the worker module and the
  `:criteria` value, then looks for an existing job with the same fingerprint, a
  state in `:states`, and a timestamp inside `:period`. The check and the write
  happen in one storage transaction. Without a match the job is inserted.
  With a match, the insert coalesces: it returns `{:ok, existing_job}` and
  writes nothing, or returns `{:error, :unique}` when `on_conflict: :error`.

  The `:unique` keys are:

    * `:period` - required. A positive integer of seconds, or `:infinity`. A job
      conflicts while the time since its `:timestamp` is less than the period.
    * `:criteria` - a function of one argument that receives the built
      `Kathikon.Job` (before storage), or a `{module, function}` pair that names
      such a function. Its return value is hashed. Defaults to the pair
      `{queue, args}`, so jobs that differ in queue or args do not conflict. The
      worker module is always part of the fingerprint. The function must return
      the same term for the same job. It runs once, in the calling process,
      before storage. If it raises, throws or exits, `insert/3` returns
      `{:error, {:unique_key_failed, reason}}`.
    * `:timestamp` - `:inserted_at` (default) or `:scheduled_at`. The time the
      period counts from. A job without `scheduled_at` uses `inserted_at`.
    * `:states` - `:successful` (default) or a non-empty list of job states that
      count as a conflict. `:successful` stands for `:scheduled`, `:available`,
      `:claimed`, `:running`, `:retryable`, `:waiting_for_children` and
      `:completed`. A job that is `:failed`, `:dead`, `:cancelled` or
      `:discarded` does not block a new insert by default.
    * `:on_conflict` - `:coalesce` (default) or `:error`.

  Fingerprints stay in storage until the pruner deletes the job. A coalesced
  insert can return a job that is already `:completed`. Check `existing_job.state`
  when that matters: a completed job means no new work will run for the insert.
  Kathikon logs a warning in that case.

  ## Returns

    * `{:ok, job}` - the stored `t:Kathikon.Job.t/0`. For a coalesced insert it is
      the existing job.
    * `{:error, :unique}` - the insert matched an existing job and
      `on_conflict: :error` is set.
    * `{:error, {:unique_key_failed, reason}}` - the `:criteria` function raised,
      threw or exited. `reason` is the exception, or `{kind, value}`.
    * `{:error, {:already_exists, id}}` - a job with the `:id` option already
      exists.
    * `{:error, :unique_not_supported}` - the storage backend has no `insert_unique/2`.
    * `{:error, {:invalid_schedule_at, reason}}` - `:schedule_at` could not be
      converted to UTC, for example `reason` is `:ambiguous_local_time` for a
      local time that the timezone skips.
    * `{:error, reason}` - the storage backend failed.

  ## Raises

    * `ArgumentError` when a `:unique` value is invalid: `:period` is not a
      positive integer or `:infinity`, `:timestamp`, `:states` or `:on_conflict`
      has another value, `:criteria` is not a one-argument function or a
      `{module, function}` pair, or the removed `:keys` or `:by` key is used.
    * `KeyError` when `:unique` is a keyword list without `:period`.
    * `FunctionClauseError` when `worker` is not an atom, `args` is not a map, or
      `:schedule_at` is not a `DateTime` or `NaiveDateTime`.

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.WelcomeEmailWorker, %{"to" => "ada@example.com"})
      iex> {job.queue, job.state, job.priority, job.attempts}
      {:default, :available, 0, 0}

  With options:

      iex> {:ok, job} =
      ...>   Kathikon.insert(MyApp.WelcomeEmailWorker, %{"to" => "ada@example.com"},
      ...>     queue: :integration,
      ...>     priority: 5,
      ...>     max_attempts: 10
      ...>   )
      iex> {job.queue, job.priority, job.max_attempts}
      {:integration, 5, 10}

  A job that starts later:

      iex> {:ok, job} = Kathikon.insert(MyApp.DigestWorker, %{}, schedule_in: 3600)
      iex> job.state
      :scheduled
      iex> {:ok, job} = Kathikon.insert(MyApp.DigestWorker, %{}, schedule_at: ~U[2999-01-01 00:00:00Z])
      iex> {job.state, job.available_at}
      {:scheduled, ~U[2999-01-01 00:00:00Z]}

  A worker that declares `unique:` coalesces duplicates. `MyApp.ThumbnailWorker`
  is unique on `args["media_id"]` for 60 seconds, so the second insert returns
  the first job:

      iex> {:ok, first} = Kathikon.insert(MyApp.ThumbnailWorker, %{"media_id" => 1, "size" => "small"})
      iex> {:ok, second} = Kathikon.insert(MyApp.ThumbnailWorker, %{"media_id" => 1, "size" => "large"})
      iex> second.id == first.id
      true
      iex> length(Kathikon.all())
      1

  `unique: false` switches the worker's setting off:

      iex> {:ok, first} = Kathikon.insert(MyApp.ThumbnailWorker, %{"media_id" => 2})
      iex> {:ok, second} = Kathikon.insert(MyApp.ThumbnailWorker, %{"media_id" => 2}, unique: false)
      iex> second.id == first.id
      false

  A unique insert with `on_conflict: :error`:

      iex> unique = [period: 60, on_conflict: :error]
      iex> {:ok, _job} = Kathikon.insert(MyApp.ImportWorker, %{"file" => "a.csv"}, unique: unique)
      iex> Kathikon.insert(MyApp.ImportWorker, %{"file" => "a.csv"}, unique: unique)
      {:error, :unique}

  A `:criteria` function that fails:

      iex> Kathikon.insert(MyApp.ImportWorker, %{}, unique: [period: 60, criteria: fn _job -> raise "boom" end])
      {:error, {:unique_key_failed, %RuntimeError{message: "boom"}}}

  An id that is taken:

      iex> {:ok, _job} = Kathikon.insert(MyApp.ImportWorker, %{}, id: "job-1")
      iex> Kathikon.insert(MyApp.ImportWorker, %{}, id: "job-1")
      {:error, {:already_exists, "job-1"}}

  An invalid `:unique` value raises:

      iex> Kathikon.insert(MyApp.ImportWorker, %{}, unique: [period: 0])
      ** (ArgumentError) unique :period must be a positive integer or :infinity, got: 0
  """
  @spec insert(module(), map(), keyword()) :: {:ok, Job.t()} | {:error, term()}
  def insert(worker, args, opts \\ []) when is_atom(worker) and is_map(args) do
    with {:ok, job, _status} <- insert_with_status(worker, args, opts) do
      {:ok, job}
    end
  end

  # The one insert pipeline. `Kathikon.Scheduler.BuiltIn` uses it too, and
  # needs to know whether a row was written or the insert coalesced.
  @doc false
  @spec insert_with_status(module(), map(), keyword()) ::
          {:ok, Job.t(), :inserted | :coalesced} | {:error, term()}
  def insert_with_status(worker, args, opts) when is_atom(worker) and is_map(args) do
    unique = Unique.resolve(worker, opts)

    with {:ok, opts} <- Kathikon.Timezone.normalize_opts(Keyword.delete(opts, :unique)),
         job = Job.build(worker, args, opts),
         {:ok, prepared} <- Unique.prepare(job, unique),
         :ok <- Queue.ensure_started(job.queue),
         {:ok, stored} <- Storage.insert_prepared(job, prepared) do
      {:ok, stored, report_insert(job, stored, worker)}
    end
  end

  # A stored id that differs from the built job means the insert coalesced
  # into an existing job: no row was written, so no `:inserted` event.
  defp report_insert(built, stored, worker) do
    if stored.id == built.id do
      Telemetry.event([:job, :inserted], %{}, metadata(stored, worker: worker))
      :inserted
    else
      report_coalesced(built, stored, worker)
      :coalesced
    end
  end

  defp report_coalesced(built, existing, worker) do
    Telemetry.event(
      [:job, :coalesced],
      %{count: 1},
      Map.merge(metadata(existing, worker: worker), %{submitted_queue: built.queue})
    )

    if existing.state == :completed do
      Logger.warning(
        "[kathikon] insert of #{inspect(worker)} coalesced into completed job " <>
          "#{existing.id}; no new work will be queued for this insert"
      )
    end

    :ok
  end

  @doc """
  Inserts many independent jobs, one storage transaction per chunk.

  Each spec is checked on its own, so some specs can fail while the rest are
  inserted. Chunks that were committed before a failure stay committed.

  ## Arguments

    * `specs` - an enumerable of job specs. A spec is `{worker, args}`,
      `{worker, args, opts}` or a map with the keys `:worker`, `:args` (default
      `%{}`) and any option of `insert/3`, such as `:queue`, `:priority`, `:id`
      or `:unique`. The `opts` of a spec are the options of `insert/3`, including
      uniqueness, with the same effect. A spec that matches none of these shapes
      is reported in `:errors` as `{:invalid_spec, spec}`.
    * `opts` - a keyword list, see below.

  ## Options

    * `:chunk_size` - a positive integer, the number of specs written per
      transaction. Defaults to `Kathikon.Config.insert_many_chunk_size/0` (500).
    * `:on_error` - `:continue` (default) records a failed spec and goes on.
      `:abort` rolls back the chunk that holds the failure and stops: the call
      returns `{:error, reason}`. Earlier chunks stay committed.
    * `:history` - `false` (default) writes no `:inserted` history event. `true`
      writes one per new job.
    * `:telemetry` - `:per_job` also emits `[:kathikon, :job, :inserted]` or
      `[:kathikon, :job, :coalesced]` for each spec. By default one `[:kathikon, :job, :inserted_many]` event is
      emitted per chunk.

  Each distinct queue gets its dispatcher started once, not once per job.
  Coalesced specs write no history. Under `telemetry: :per_job` each one emits
  `[:kathikon, :job, :coalesced]`.

  ## Returns

    * `{:ok, result}` - `result` is a `t:insert_many_result/0`. Within one chunk,
      specs that failed before storage (for example
      `{:unique_key_failed, reason}`) come first in `:errors`, then storage
      errors: `:unique` (a spec with `on_conflict: :error` matched an existing
      job), `{:already_exists, id}`, `{:invalid_spec, spec}`, `{:invalid_unique, message}`,
      `{:invalid_schedule_at, reason}` and `:unique_not_supported`.
    * `{:error, {:invalid_chunk_size, value}}` - `:chunk_size` is not a positive
      integer. Nothing is inserted.
    * `{:error, reason}` - with `on_error: :abort`, the reason of the first
      failure: `{:unique_key_failed, reason}`, `:unique` or
      `{:already_exists, id}`. Also returned when the storage backend fails.

  Invalid specs and invalid `:unique` options do not raise. Each one is a per-index
  error, see Returns. For example:

      # The second spec coalesces into the first; the third conflicts with a
      # job inserted earlier under on_conflict: :error.
      unique = [period: 60]

      {:ok, %{inserted: 2, coalesced: 1, ids: [a, a], errors: [{2, :unique}]}} =
        Kathikon.insert_many([
          {MyApp.MediaWorker, %{"media_id" => 1}, [unique: unique]},
          {MyApp.MediaWorker, %{"media_id" => 1}, [unique: unique]},
          {MyApp.MediaWorker, %{"media_id" => 2}, [unique: [period: 60, on_conflict: :error]]}
        ])

      {:ok, %{inserted: 1, errors: [{1, {:invalid_spec, :oops}}]}} =
        Kathikon.insert_many([{MyApp.EmailWorker, %{}}, :oops])

  See `docs/guides/bulk-enqueue.md`.

  ## Examples

      iex> {:ok, result} =
      ...>   Kathikon.insert_many([
      ...>     {MyApp.ImportWorker, %{"n" => 1}},
      ...>     {MyApp.ImportWorker, %{"n" => 2}, [priority: 5, queue: :integration]},
      ...>     %{worker: MyApp.ImportWorker, args: %{"n" => 3}, max_attempts: 2}
      ...>   ])
      iex> {result.inserted, result.coalesced, result.errors, length(result.ids)}
      {3, 0, [], 3}

  Specs that match an existing unique job coalesce. Here two specs share a
  `media_id`, so one job is written and `inserted - coalesced` is 1:

      iex> {:ok, result} =
      ...>   Kathikon.insert_many([
      ...>     {MyApp.ThumbnailWorker, %{"media_id" => 1}},
      ...>     {MyApp.ThumbnailWorker, %{"media_id" => 1}}
      ...>   ])
      iex> {result.inserted, result.coalesced, length(Enum.uniq(result.ids))}
      {2, 1, 1}

  A failed spec is reported with its index in the input:

      iex> {:ok, result} =
      ...>   Kathikon.insert_many([
      ...>     {MyApp.ImportWorker, %{}, [id: "dup"]},
      ...>     {MyApp.ImportWorker, %{}, [id: "dup"]}
      ...>   ])
      iex> {result.inserted, result.errors}
      {1, [{1, {:already_exists, "dup"}}]}

  With `on_error: :abort` the chunk is rolled back:

      iex> Kathikon.insert_many(
      ...>   [{MyApp.ImportWorker, %{}, [id: "dup"]}, {MyApp.ImportWorker, %{}, [id: "dup"]}],
      ...>   on_error: :abort
      ...> )
      {:error, {:already_exists, "dup"}}
      iex> Kathikon.all()
      []

  An invalid chunk size:

      iex> Kathikon.insert_many([{MyApp.ImportWorker, %{}}], chunk_size: 0)
      {:error, {:invalid_chunk_size, 0}}

  History events are written only on request:

      iex> {:ok, %{ids: [quiet]}} = Kathikon.insert_many([{MyApp.ImportWorker, %{}}])
      iex> Kathikon.history(quiet)
      {:ok, []}
      iex> {:ok, %{ids: [loud]}} = Kathikon.insert_many([{MyApp.ImportWorker, %{}}], history: true)
      iex> {:ok, [event]} = Kathikon.history(loud)
      iex> event.event
      :inserted
  """
  @spec insert_many(Enumerable.t(), keyword()) :: {:ok, insert_many_result()} | {:error, term()}
  def insert_many(specs, opts \\ []) do
    Kathikon.InsertMany.run(specs, opts)
  end

  @doc """
  Schedules a job at a time, after a delay, or on a cron expression.

  A one-time schedule (`:at` or `:in`) inserts a job that starts as `:scheduled`
  (or as `:available` when `:at` is not in the future). A cron schedule
  registers a recurring schedule with the configured scheduler adapter
  (`config :kathikon, scheduler: ...`, `Kathikon.Scheduler.BuiltIn` by default).
  The built-in adapter inserts a job each time the expression matches. When
  `:cron` is present the call is a cron schedule and `:at` and `:in` are
  ignored. Otherwise `:at` wins over `:in`.

  Naive datetimes and cron expressions use the configured timezone, which needs
  `config :elixir, :time_zone_database, Tzdata.TimeZoneDatabase`.

  ## Arguments

    * `worker` - a module that implements `Kathikon.Worker`.
    * `args` - a map passed to `perform/1`.
    * `opts` - a keyword list, see below. One of `:at`, `:in` or `:cron` is
      required.

  ## Options

    * `:at` - a `DateTime` or `NaiveDateTime` for a one-time run.
    * `:in` - seconds from now, an integer, for a one-time run.
    * `:cron` - a 5-field cron expression (or a preset such as `"@daily"`) for a
      recurring schedule.
    * `:queue`, `:priority`, `:max_attempts`, `:unique`, `:id` - as in
      `insert/3`. For a cron schedule they apply to every job it inserts.

  ## Returns

    * `{:ok, job_id}` - for a one-time schedule, the id of the new job (or of the
      existing job when a unique insert coalesced).
    * `{:ok, schedule_id}` - for a cron schedule, the id of the registered
      schedule. Manage it with `Kathikon.Scheduler`.
    * `{:error, :missing_schedule_option}` - none of `:at`, `:in`, `:cron` is set.
    * `{:error, :invalid_cron}` - the cron expression does not parse.
    * `{:error, reason}` - any error of `insert/3` for a one-time schedule, or a
      scheduler adapter error.

  See `Kathikon.Scheduler` and `docs/scheduling.md`.

  ## Examples

      iex> {:ok, job_id} = Kathikon.schedule(MyApp.DigestWorker, %{}, in: 3600)
      iex> {:ok, job} = Kathikon.fetch(job_id)
      iex> job.state
      :scheduled

      iex> at = DateTime.add(DateTime.utc_now(), 5, :second)
      iex> {:ok, job_id} = Kathikon.schedule(MyApp.ReportWorker, %{}, at: at)
      iex> {:ok, job} = Kathikon.fetch(job_id)
      iex> job.worker
      MyApp.ReportWorker

  A cron schedule returns the id of the schedule:

      iex> {:ok, schedule_id} =
      ...>   Kathikon.schedule(MyApp.DigestWorker, %{"list" => "all"}, cron: "0 9 * * *")
      iex> {:ok, schedule} = Kathikon.Scheduler.fetch_schedule(schedule_id)
      iex> schedule.cron
      "0 9 * * *"

  Errors:

      iex> Kathikon.schedule(MyApp.DigestWorker, %{})
      {:error, :missing_schedule_option}
      iex> Kathikon.schedule(MyApp.DigestWorker, %{}, cron: "not a cron")
      {:error, :invalid_cron}
  """
  @spec schedule(module(), map(), keyword()) :: {:ok, term()} | {:error, term()}
  def schedule(worker, args, opts \\ []) do
    if Enum.any?([:at, :in, :cron], &Keyword.has_key?(opts, &1)) do
      Kathikon.Scheduler.schedule(worker, args, opts)
    else
      {:error, :missing_schedule_option}
    end
  end

  @doc """
  Claims a job by id and moves it to `:running`.

  This is for external runners and management tools. Normal application code lets
  the queue dispatchers claim jobs. The claim and the move to `:running` are two
  atomic steps, and both are recorded in the job history. The call emits
  `[:kathikon, :job, :claimed]` and `[:kathikon, :job, :started]`. It does not
  call `perform/1` and does not honour a paused queue.

  A job can be claimed when it is `:available` or `:retryable` and its
  `available_at` has passed.

  ## Arguments

    * `job_id` - the job id, a string.
    * `opts` - a keyword list, see below.

  ## Options

    * `:node` - the claiming node. Defaults to `node()`.
    * `:pid` - the claiming process. Defaults to `self()`. Stored as a string.
    * `:dispatcher_id` - identifies the claimant, any term. Defaults to `self()`.
      Claiming a job that is already `:claimed` by the same `:dispatcher_id`
      succeeds and starts it.

  ## Returns

    * `{:ok, job}` - the job, now `:running`, with `claimant` set.
    * `{:error, :not_found}` - no job has this id.
    * `{:error, :not_claimable}` - the job is not `:available` or `:retryable`, or
      it is not due yet (for example it is `:scheduled`, `:running` or a
      `:retryable` job still in backoff).
    * `{:error, :already_claimed}` - another claimant holds the job in `:claimed`.
    * `{:error, reason}` - the storage backend failed.

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.ImportWorker, %{})
      iex> {:ok, running} = Kathikon.claim(job.id)
      iex> {running.state, running.attempts, running.claimant.node == node()}
      {:running, 0, true}
      iex> Kathikon.claim(job.id)
      {:error, :not_claimable}
      iex> Kathikon.claim("missing")
      {:error, :not_found}

  A scheduled job is not due:

      iex> {:ok, job} = Kathikon.insert(MyApp.ImportWorker, %{}, schedule_in: 3600)
      iex> Kathikon.claim(job.id)
      {:error, :not_claimable}
  """
  @spec claim(String.t(), keyword()) :: {:ok, Job.t()} | {:error, term()}
  def claim(job_id, opts \\ []) do
    claimant = build_claimant(opts)

    with {:ok, claimed} <- Storage.claim_job(job_id, claimant),
         {:ok, running} <- Storage.start_job(claimed, claimant) do
      Telemetry.event([:job, :claimed], %{}, metadata(running))
      Telemetry.event([:job, :started], %{}, metadata(running))
      {:ok, running}
    end
  end

  @doc """
  Claims up to `:limit` due jobs from a queue and moves them to `:running`.

  Jobs are taken highest priority first, then oldest `available_at` first.
  Like `claim/2`, this is for external runners. It does not call `perform/1` and
  does not honour a paused queue. It emits `[:kathikon, :job, :claimed]` and
  `[:kathikon, :job, :started]` for each job.

  ## Arguments

    * `queue` - the queue name, an atom.
    * `opts` - a keyword list, see below.

  ## Options

    * `:limit` - a positive integer, the maximum number of jobs. Defaults to `1`.
    * `:node`, `:pid`, `:dispatcher_id` - as in `claim/2`.

  ## Returns

    * `{:ok, jobs}` - the claimed jobs, all `:running`. The list is empty when no
      job is due.
    * `{:error, reason}` - the storage backend failed.

  ## Raises

  `FunctionClauseError` when `:limit` is not a positive integer.

  ## Examples

      iex> {:ok, _low} = Kathikon.insert(MyApp.ImportWorker, %{"n" => 1}, queue: :integration)
      iex> {:ok, high} = Kathikon.insert(MyApp.ImportWorker, %{"n" => 2}, queue: :integration, priority: 5)
      iex> {:ok, [first]} = Kathikon.claim_available(:integration)
      iex> {first.id == high.id, first.state}
      {true, :running}
      iex> {:ok, rest} = Kathikon.claim_available(:integration, limit: 10)
      iex> length(rest)
      1
      iex> Kathikon.claim_available(:integration)
      {:ok, []}
  """
  @spec claim_available(atom(), keyword()) :: {:ok, [Job.t()]} | {:error, term()}
  def claim_available(queue, opts \\ []) do
    limit = Keyword.get(opts, :limit, 1)
    claimant = build_claimant(opts)

    with {:ok, running} <- Storage.claim_and_start_available_jobs(queue, limit, claimant) do
      for job <- running do
        Telemetry.event([:job, :claimed], %{}, metadata(job))
        Telemetry.event([:job, :started], %{}, metadata(job))
      end

      {:ok, running}
    end
  end

  @doc """
  Returns the durable history events of a job, oldest first.

  Every state change writes an event. `insert_many/2` writes the `:inserted`
  event only with `history: true`. Events of a deleted job are deleted with it.

  ## Arguments

    * `job_id` - the job id, a string.

  ## Returns

    * `{:ok, events}` - a list of `t:history_event/0`. The list is empty when the
      job has no events or does not exist.
    * `{:error, reason}` - the storage backend failed.

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.ImportWorker, %{})
      iex> {:ok, _running} = Kathikon.claim(job.id)
      iex> {:ok, events} = Kathikon.history(job.id)
      iex> Enum.map(events, & &1.event)
      [:inserted, :claimed, :started]
      iex> Kathikon.history("missing")
      {:ok, []}
  """
  @spec history(String.t()) :: {:ok, [history_event()]} | {:error, term()}
  def history(job_id), do: Storage.list_history(job_id)

  @doc """
  Returns the job together with its history size, for dashboards.

  ## Arguments

    * `job_id` - the job id, a string.

  ## Returns

    * `{:ok, status}` - a `t:status/0` map.
    * `{:error, :not_found}` - no job has this id.
    * `{:error, reason}` - the storage backend failed.

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.ImportWorker, %{})
      iex> {:ok, status} = Kathikon.status(job.id)
      iex> {status.state, status.history_count, status.job.id == job.id, status.job.attempt}
      {:available, 1, true, 0}
      iex> Kathikon.status("missing")
      {:error, :not_found}
  """
  @spec status(String.t()) :: {:ok, status()} | {:error, term()}
  def status(job_id) do
    with {:ok, job} <- Storage.fetch(job_id),
         {:ok, events} <- Storage.list_history(job_id) do
      {:ok, %{job: Job.to_map(job), history_count: length(events), state: job.state}}
    end
  end

  @doc """
  Cancels a job that has not started.

  Only a job in `:scheduled`, `:available` or `:claimed` can be cancelled. The
  job moves to `:cancelled`, the call emits `[:kathikon, :job, :cancel]`, and the
  history event `:cancelled` records `reason` in its metadata.

  ## Arguments

    * `job_id` - the job id, a string.
    * `reason` - any term that is recorded in the history event. Defaults to
      `nil`.

  ## Returns

    * `{:ok, job}` - the cancelled job.
    * `{:error, :executing}` - the job is `:running`. A running job is not
      interrupted.
    * `{:error, {:invalid_state, state}}` - the job is already `:completed`,
      `:cancelled`, `:discarded` or `:dead`.
    * `{:error, {:invalid_transition, state, :cancelled}}` - the job is
      `:retryable`, `:failed` or `:waiting_for_children`, which cannot be
      cancelled.
    * `{:error, :not_found}` - no job has this id.
    * `{:error, reason}` - the storage backend failed.

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.ImportWorker, %{}, schedule_in: 3600)
      iex> {:ok, cancelled} = Kathikon.cancel(job.id, :user_requested)
      iex> {cancelled.state, cancelled.cancelled_at != nil}
      {:cancelled, true}
      iex> {:ok, events} = Kathikon.history(job.id)
      iex> List.last(events).metadata.reason
      :user_requested
      iex> Kathikon.cancel(job.id)
      {:error, {:invalid_state, :cancelled}}

  A running job cannot be cancelled:

      iex> {:ok, job} = Kathikon.insert(MyApp.ImportWorker, %{})
      iex> {:ok, _running} = Kathikon.claim(job.id)
      iex> Kathikon.cancel(job.id)
      {:error, :executing}
      iex> Kathikon.cancel("missing")
      {:error, :not_found}
  """
  @spec cancel(String.t(), term()) :: {:ok, Job.t()} | {:error, term()}
  def cancel(job_id, reason \\ nil) do
    case Storage.cancel_job(job_id, reason, %{}) do
      {:error, :running} ->
        {:error, :executing}

      other ->
        tap(other, fn
          {:ok, job} -> Telemetry.event([:job, :cancel], %{}, metadata(job))
          _ -> :ok
        end)
    end
  end

  @doc """
  Retries a `:retryable` job now, or after a delay, without waiting for its backoff.

  The job keeps its id, `attempts` and `errors`. It moves to `:available`, or to
  `:scheduled` when `:in` is positive. The call emits
  `[:kathikon, :job, :retried]`. A `:dead` job cannot be retried in place. Use
  `rerun/2` or `retry_dead/2` for it.

  ## Arguments

    * `job_id` - the job id, a string.
    * `opts` - a keyword list, see below.

  ## Options

    * `:in` - seconds from now, a non-negative integer. Defaults to `0`. A value
      above `0` moves the job to `:scheduled` until then.

  ## Returns

    * `{:ok, job}` - the job, now `:available` or `:scheduled`.
    * `{:error, {:invalid_state, state}}` - the job is not `:retryable`,
      `:failed` or `:dead`.
    * `{:error, {:invalid_transition, state, target}}` - the job is `:failed` or
      `:dead`, which have no transition to `target` (`:available` or
      `:scheduled`).
    * `{:error, :not_found}` - no job has this id.
    * `{:error, reason}` - the storage backend failed.

  ## Examples

  A worker that fails leaves the job `:retryable` with a backoff:

      iex> {:ok, job} = Kathikon.insert(MyApp.FlakyWorker, %{}, max_attempts: 5)
      iex> :ok = MyApp.QueueRunner.drain(:default)
      iex> {:ok, failed} = Kathikon.fetch(job.id)
      iex> {failed.state, failed.attempts}
      {:retryable, 1}
      iex> {:ok, retried} = Kathikon.retry(job.id)
      iex> {retried.state, retried.attempts}
      {:available, 1}

  The doctests use `MyApp.QueueRunner.drain/1`, a test helper that resumes the
  queue, waits until its jobs have run and pauses it again.

  With a delay, and for a job that cannot be retried:

      iex> {:ok, job} = Kathikon.insert(MyApp.FlakyWorker, %{}, max_attempts: 5)
      iex> :ok = MyApp.QueueRunner.drain(:default)
      iex> {:ok, retried} = Kathikon.retry(job.id, in: 60)
      iex> retried.state
      :scheduled
      iex> {:ok, fresh} = Kathikon.insert(MyApp.ImportWorker, %{})
      iex> Kathikon.retry(fresh.id)
      {:error, {:invalid_state, :available}}
  """
  @spec retry(String.t(), keyword()) :: {:ok, Job.t()} | {:error, term()}
  def retry(job_id, opts \\ []) do
    Storage.retry_job(job_id, opts)
    |> tap(fn
      {:ok, job} -> Telemetry.event([:job, :retried], %{}, metadata(job))
      _ -> :ok
    end)
  end

  @doc """
  Inserts a new job that repeats an existing job. The original is not changed.

  The new job copies the worker, the args and the queue of the original. It does
  not copy `priority`, `max_attempts` or `result_mode`, so they take the
  defaults unless passed in `opts`. It sets `rerun_of` to `job_id` and
  `original_job_id` to the original's own `original_job_id`, or to `job_id` when
  that is `nil`. The history of the original gets a `:rerun_requested` event
  that names the new job.

  The new job goes through `insert/3` with `unique: false`, so a unique worker does not
  coalesce the rerun into the job it repeats. Pass `unique:` to opt back in. If an explicit
  `unique:` still matches the original job, the call returns `{:error, :coalesced}`.

  ## Arguments

    * `job_id` - the id of the job to repeat. The job can be in any state.
    * `opts` - a keyword list of `insert/3` options. `:queue`, `:priority` and
      `:max_attempts` default to the original's values.

  ## Returns

    * `{:ok, job}` - the new job.
    * `{:error, :coalesced}` - an explicit `unique:` matched the original job, so no
      rerun was created.
    * `{:error, :not_found}` - no job has this id.
    * `{:error, reason}` - any error of `insert/3`.

  ## Examples

      iex> {:ok, original} = Kathikon.insert(MyApp.FlakyWorker, %{"n" => 1}, max_attempts: 1)
      iex> :ok = MyApp.QueueRunner.drain(:default)
      iex> {:ok, rerun} = Kathikon.rerun(original.id)
      iex> {rerun.state, rerun.rerun_of == original.id, rerun.original_job_id == original.id}
      {:available, true, true}
      iex> {:ok, original} = Kathikon.fetch(original.id)
      iex> original.state
      :dead
      iex> Kathikon.rerun("missing")
      {:error, :not_found}
  """
  @spec rerun(String.t(), keyword()) :: {:ok, Job.t()} | {:error, term()}
  def rerun(job_id, opts \\ []) do
    with {:ok, original} <- Storage.fetch(job_id) do
      rerun_opts =
        [
          unique: false,
          queue: original.queue,
          priority: original.priority,
          max_attempts: original.max_attempts
        ]
        |> Keyword.merge(opts)
        |> Keyword.merge(rerun_of: job_id, original_job_id: original.original_job_id || job_id)

      insert(original.worker, original.args, rerun_opts)
      |> case do
        # An explicit `unique:` coalesced back into the original job: no rerun.
        {:ok, %Job{id: ^job_id}} -> {:error, :coalesced}
        other -> other
      end
      |> tap(fn
        {:ok, job} ->
          Storage.insert_history_event(job_id, %{
            id: random_id(),
            job_id: job_id,
            event: :rerun_requested,
            from_state: original.state,
            to_state: job.state,
            metadata: %{rerun_job_id: job.id},
            inserted_at: DateTime.utc_now()
          })

        _ ->
          :ok
      end)
    end
  end

  @doc """
  Lists the jobs in the dead-letter state (`:dead`).

  A job is `:dead` when it failed on its last allowed attempt.

  ## Options

    * `:queue` - only jobs of this queue, an atom. Defaults to all queues.

  ## Returns

    * `{:ok, jobs}` - a list of `t:Kathikon.Job.t/0`.
    * `{:error, reason}` - the storage backend failed.

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.FlakyWorker, %{}, max_attempts: 1)
      iex> :ok = MyApp.QueueRunner.drain(:default)
      iex> {:ok, dead} = Kathikon.dead_jobs()
      iex> Enum.map(dead, & &1.id) == [job.id]
      true
      iex> Kathikon.dead_jobs(queue: :integration)
      {:ok, []}
  """
  @spec dead_jobs(keyword()) :: {:ok, [Job.t()]} | {:error, term()}
  def dead_jobs(opts \\ []), do: Storage.list_dead_jobs(opts)

  @doc """
  Repeats a dead-letter job by inserting a linked rerun.

  This is `rerun/2`: the dead job stays `:dead` and a new job is inserted.

  ## Arguments

    * `job_id` - the id of the dead job.
    * `opts` - `insert/3` options, as in `rerun/2`.

  ## Returns

  The same values as `rerun/2`.

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.FlakyWorker, %{}, max_attempts: 1)
      iex> :ok = MyApp.QueueRunner.drain(:default)
      iex> {:ok, rerun} = Kathikon.retry_dead(job.id)
      iex> {rerun.state, rerun.rerun_of == job.id}
      {:available, true}
  """
  @spec retry_dead(String.t(), keyword()) :: {:ok, Job.t()} | {:error, term()}
  def retry_dead(job_id, opts \\ []), do: rerun(job_id, opts)

  @doc """
  Discards a job permanently, with a reason.

  Use it to clear a job from the dead-letter list once you have decided it will
  not be retried. The job moves to `:discarded`, `last_error` holds the reason,
  and the history event `:discarded` records it. The pruner then deletes it after
  `retention_period`, which it never does for a `:dead` job.

  Storage allows the move from `:dead`, `:failed` and `:running`. A job that is
  already `:discarded` is returned unchanged.

  ## Arguments

    * `job_id` - the job id, a string.
    * `reason` - any term. Defaults to `nil`, which is stored as
      `:dead_discarded`.

  ## Returns

    * `{:ok, job}` - the discarded job.
    * `{:error, {:invalid_state, state}}` - the job is `:completed`, `:cancelled`
      or `:waiting_for_children`.
    * `{:error, {:invalid_transition, state, :discarded}}` - the job is in a state
      with no transition to `:discarded`, such as `:available`, `:scheduled`,
      `:claimed` or `:retryable`.
    * `{:error, :not_found}` - no job has this id.
    * `{:error, reason}` - the storage backend failed.

  ## Examples

  A job that failed its only attempt is `:dead`. Discarding it records the reason:

      iex> {:ok, job} = Kathikon.insert(MyApp.FlakyWorker, %{}, max_attempts: 1)
      iex> :ok = MyApp.QueueRunner.drain(:default)
      iex> {:ok, dead} = Kathikon.fetch(job.id)
      iex> dead.state
      :dead
      iex> {:ok, discarded} = Kathikon.discard_dead(job.id, :no_longer_needed)
      iex> {discarded.state, discarded.last_error}
      {:discarded, ":no_longer_needed"}
      iex> {:ok, ^discarded} = Kathikon.discard_dead(job.id)
      iex> {:ok, dead_jobs} = Kathikon.dead_jobs()
      iex> Enum.any?(dead_jobs, &(&1.id == job.id))
      false

  A job that has not run cannot be discarded. Cancel it instead:

      iex> {:ok, job} = Kathikon.insert(MyApp.ImportWorker, %{})
      iex> Kathikon.discard_dead(job.id)
      {:error, {:invalid_transition, :available, :discarded}}
      iex> Kathikon.discard_dead("missing")
      {:error, :not_found}
  """
  @spec discard_dead(String.t(), term()) :: {:ok, Job.t()} | {:error, term()}
  def discard_dead(job_id, reason \\ nil),
    do: Storage.discard_job(job_id, reason || :dead_discarded, %{})

  @doc """
  Pauses a queue: its dispatcher stops claiming new jobs.

  Jobs that are already running finish. Inserts into the queue still work. The
  pause is held in memory on this node and is lost when Kathikon restarts. It does
  not affect `claim/2` and `claim_available/2`.

  ## Arguments

    * `queue` - the queue name, an atom. The queue does not have to exist.

  ## Examples

      iex> :ok = Kathikon.pause_queue(:integration)
      iex> Kathikon.queue_status(:integration).paused
      true
  """
  @spec pause_queue(atom()) :: :ok
  def pause_queue(queue), do: QueueControl.pause(queue)

  @doc """
  Resumes a paused queue.

  Resuming a queue that is not paused is a no-op.

  ## Arguments

    * `queue` - the queue name, an atom.

  ## Examples

      iex> :ok = Kathikon.pause_queue(:integration)
      iex> :ok = Kathikon.resume_queue(:integration)
      iex> Kathikon.queue_status(:integration).paused
      false
  """
  @spec resume_queue(atom()) :: :ok
  def resume_queue(queue), do: QueueControl.resume(queue)

  @doc """
  Returns the pause status of a queue.

  ## Arguments

    * `queue` - the queue name, an atom.

  ## Returns

  A map with `:queue` (the name) and `:paused` (`true` or `false`).

  ## Examples

      iex> :ok = Kathikon.pause_queue(:integration)
      iex> Kathikon.queue_status(:integration)
      %{queue: :integration, paused: true}
      iex> Kathikon.queue_status(:unknown_queue)
      %{queue: :unknown_queue, paused: false}
  """
  @spec queue_status(atom()) :: map()
  def queue_status(queue), do: QueueControl.status(queue)

  @doc """
  Returns the jobs whose `parent_job_id` or `batch_id` is `job_id`.

  Batches and the `:parent_job_id` and `:batch_id` options of `insert/3` set these
  links. The function reads every job in storage, so use it for small data sets.

  ## Arguments

    * `job_id` - the parent job id or the batch id, a string.

  ## Returns

    * `{:ok, jobs}` - the linked jobs. The list is empty when there are none.
    * `{:error, reason}` - the storage backend failed.

  ## Examples

      iex> {:ok, child} = Kathikon.insert(MyApp.ImportWorker, %{}, parent_job_id: "parent-1")
      iex> {:ok, children} = Kathikon.children("parent-1")
      iex> Enum.map(children, & &1.id) == [child.id]
      true
      iex> Kathikon.children("no-such-parent")
      {:ok, []}
  """
  @spec children(String.t()) :: {:ok, [Job.t()]} | {:error, term()}
  def children(job_id) do
    with {:ok, jobs} <- Storage.list_jobs([]) do
      {:ok,
       Enum.filter(jobs, fn job -> job.parent_job_id == job_id or job.batch_id == job_id end)}
    end
  end

  @doc """
  Returns the result of a completed job.

  The result is the value a worker returned in `{:ok, value}`, or `:ok` when it
  returned `:ok`. It is `nil` when the job was inserted with `result: :discard`.
  Only a `:completed` job has a result.

  ## Arguments

    * `job_id` - the job id, a string.

  ## Returns

    * `{:ok, result}` - the stored result, any term.
    * `{:error, {:invalid_state, state}}` - the job is not `:completed`.
    * `{:error, :not_found}` - no job has this id.
    * `{:error, reason}` - the storage backend failed.

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.ReportExportWorker, %{"report_id" => 7})
      iex> Kathikon.result(job.id)
      {:error, {:invalid_state, :available}}
      iex> :ok = MyApp.QueueRunner.drain(:default)
      iex> Kathikon.result(job.id)
      {:ok, %{"rows" => 3}}

  With `result: :discard` the value is not kept:

      iex> {:ok, job} = Kathikon.insert(MyApp.ReportExportWorker, %{"report_id" => 7}, result: :discard)
      iex> :ok = MyApp.QueueRunner.drain(:default)
      iex> Kathikon.result(job.id)
      {:ok, nil}
      iex> Kathikon.result("missing")
      {:error, :not_found}
  """
  @spec result(String.t()) :: {:ok, term()} | {:error, term()}
  def result(job_id) do
    with {:ok, job} <- Storage.fetch(job_id) do
      if job.state == :completed,
        do: {:ok, job.result},
        else: {:error, {:invalid_state, job.state}}
    end
  end

  @doc """
  Returns the errors recorded for a job, oldest first.

  Each failed attempt appends an entry. An entry is a map with atom keys:
  `:attempt` (the attempt number), `:at` (an ISO 8601 UTC string) and `:reason`
  (a string, the `inspect/2` of the error term).

  ## Arguments

    * `job_id` - the job id, a string.

  ## Returns

    * `{:ok, errors}` - the entries. The list is empty when no attempt failed.
    * `{:error, :not_found}` - no job has this id.
    * `{:error, reason}` - the storage backend failed.

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.FlakyWorker, %{}, max_attempts: 5)
      iex> Kathikon.errors(job.id)
      {:ok, []}
      iex> :ok = MyApp.QueueRunner.drain(:default)
      iex> {:ok, [error]} = Kathikon.errors(job.id)
      iex> {error.attempt, error.reason, is_binary(error.at)}
      {1, ":timeout", true}
      iex> Kathikon.errors("missing")
      {:error, :not_found}
  """
  @spec errors(String.t()) :: {:ok, [%{atom() => term()}]} | {:error, term()}
  def errors(job_id) do
    with {:ok, job} <- Storage.fetch(job_id) do
      {:ok, job.errors}
    end
  end

  @doc """
  Fetches a job by id.

  ## Arguments

    * `job_id` - the job id, a string.

  ## Returns

    * `{:ok, job}` - the `t:Kathikon.Job.t/0`.
    * `{:error, :not_found}` - no job has this id.
    * `{:error, reason}` - the storage backend failed.

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.ImportWorker, %{"file" => "a.csv"})
      iex> {:ok, found} = Kathikon.fetch(job.id)
      iex> {found.state, found.args}
      {:available, %{"file" => "a.csv"}}
      iex> Kathikon.fetch("missing")
      {:error, :not_found}
  """
  @spec fetch(String.t()) :: {:ok, Job.t()} | {:error, term()}
  def fetch(job_id), do: Storage.fetch(job_id)

  @doc """
  Returns every job in storage.

  This reads the whole job table. Use it in tests, debugging and small reports,
  not on hot paths.

  ## Examples

      iex> {:ok, _job} = Kathikon.insert(MyApp.ImportWorker, %{})
      iex> Enum.count(Kathikon.all(), &(&1.state == :available))
      1
      iex> Enum.count(Kathikon.all(), &(&1.state == :completed))
      0
  """
  @spec all() :: [Job.t()]
  def all, do: Storage.all()

  @doc """
  Starts the dispatcher of a queue if it is not running.

  `insert/3` and `schedule/3` call this for you. Call it to start a queue that no
  job has been inserted into yet. It does nothing when
  `config :kathikon, dispatch: false`. A queue that is not in the `:queues`
  config runs with a concurrency of 10.

  ## Arguments

    * `queue` - the queue name, an atom.

  ## Returns

  `:ok` when the dispatcher runs (or `dispatch` is off). If the supervisor cannot
  start the dispatcher, the error value of `DynamicSupervisor.start_child/2` is
  returned instead.

  ## Examples

      iex> Kathikon.start_queue(:integration)
      :ok
      iex> Kathikon.start_queue(:integration)
      :ok
  """
  @spec start_queue(atom()) :: :ok
  def start_queue(queue) when is_atom(queue), do: Queue.ensure_started(queue)

  defp build_claimant(opts) do
    %{
      node: Keyword.get(opts, :node, node()),
      pid: inspect(Keyword.get(opts, :pid, self())),
      claimed_at: DateTime.utc_now(),
      dispatcher_id: Keyword.get(opts, :dispatcher_id, self())
    }
  end

  defp metadata(%Job{} = job, extra \\ []) do
    Enum.into(extra, %{
      queue: job.queue,
      job_id: job.id,
      worker: job.worker,
      state: job.state,
      attempt: job.attempts,
      node: job.node || node()
    })
  end

  defp random_id do
    Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
  end
end
