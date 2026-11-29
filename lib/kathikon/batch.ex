defmodule Kathikon.Batch do
  @moduledoc """
  Parent/child batch workflows: fan out many child jobs, then run one
  continuation job when the children finish.

  A batch belongs to a parent job that is `:running`. The parent hands work to
  child jobs and waits in the `:waiting_for_children` state, which is stored,
  so the wait survives a restart and holds no BEAM process. When the children
  finish and the success policy is met, the parent completes and an optional
  continuation job (`:on_complete`) is inserted.

  Use `Kathikon.insert_many/2` instead when the jobs are independent and
  nothing has to run after them.

  ## Lifecycle

    1. `open/2` writes a batch with status `:loading` and leaves the parent `:running`.
    2. `append/3` inserts children. Each call adds to `expected_count`. A child
       can be claimed as soon as it is inserted.
    3. `close/1` seals the batch. The batch becomes `:running` and the parent moves to
       `:waiting_for_children`. `append/3` now returns `{:error, :closed}`.
    4. Each finished child updates the counters. When `pending_count` reaches
       zero, the success policy decides the outcome.
    5. On success the parent completes with result `%{batch_id: batch_id}`, the batch
       becomes `:completed` and the `:on_complete` job is inserted into the
       `:default` queue. On failure the parent is failed with the reason
       `:batch_failed` (it ends `:dead`) and the batch becomes `:failed`.

  `start/3` runs steps 1 to 3 for a list of children that is already known.
  Children that finish before `close/1` are counted, but the outcome is only
  decided after `close/1`.

  ## Success policies

  `:success_policy` is evaluated once, when the last child has finished.
  A child counts as a success when it is `:completed`, as a failure when it is
  `:failed`, `:dead` or `:discarded`, and as cancelled when it is `:cancelled`.

    * `:all_succeeded` (default): no failures and no cancellations.
    * `{:at_least, n}`: `success_count >= n`.
    * `:allow_partial`: at least one success.

  A batch with no children succeeds under `:all_succeeded` and `{:at_least, 0}`,
  and fails under `:allow_partial` and `{:at_least, n}` with `n` above zero.

  With `:all_succeeded`, one dead child fails the batch:

      iex> {:ok, parent} = Kathikon.insert(MyApp.ImportWorker, %{})
      iex> {:ok, parent} = Kathikon.claim(parent.id)
      iex> specs = [{MyApp.FlakyWorker, %{}, [max_attempts: 1]}]
      iex> {:ok, batch} = Kathikon.Batch.start(parent.id, specs, on_complete: {MyApp.ReduceWorker, %{}})
      iex> {:ok, [child_id]} = Kathikon.Batch.children(batch.batch_id)
      iex> {:ok, _running} = Kathikon.claim(child_id)
      iex> {:ok, dead} = Kathikon.Storage.fail_job(child_id, :timeout, %{attempt: 1})
      iex> :ok = Kathikon.Batch.handle_child_finished(dead)
      iex> {:ok, batch} = Kathikon.Batch.status(batch.batch_id)
      iex> {batch.status, batch.failure_count}
      {:failed, 1}
      iex> {:ok, parent} = Kathikon.fetch(parent.id)
      iex> parent.state
      :dead
      iex> Enum.any?(Kathikon.all(), &(&1.worker == MyApp.ReduceWorker))
      false

  ## Fan-out and fan-in

  The example below drives the batch by hand. In a running system the queue
  dispatchers claim the children and call `handle_child_finished/1` for each one.

      iex> {:ok, parent} = Kathikon.insert(MyApp.ImportWorker, %{})
      iex> {:ok, parent} = Kathikon.claim(parent.id)
      iex> specs = [
      ...>   {MyApp.EmailWorker, %{"to" => "a@example.com"}, []},
      ...>   {MyApp.EmailWorker, %{"to" => "b@example.com"}, []}
      ...> ]
      iex> {:ok, batch} =
      ...>   Kathikon.Batch.start(parent.id, specs, on_complete: {MyApp.ReduceWorker, %{"report" => "done"}})
      iex> {batch.status, batch.pending_count, batch.expected_count}
      {:running, 2, 2}
      iex> {:ok, child_ids} = Kathikon.Batch.children(batch.batch_id)
      iex> Enum.each(child_ids, fn id ->
      ...>   {:ok, _running} = Kathikon.claim(id)
      ...>   {:ok, done} = Kathikon.Storage.complete_job(id, :ok, %{attempt: 1})
      ...>   :ok = Kathikon.Batch.handle_child_finished(done)
      ...> end)
      :ok
      iex> {:ok, batch} = Kathikon.Batch.status(batch.batch_id)
      iex> {batch.status, batch.success_count}
      {:completed, 2}
      iex> {:ok, parent} = Kathikon.fetch(parent.id)
      iex> parent.state
      :completed
      iex> Enum.any?(Kathikon.all(), &(&1.worker == MyApp.ReduceWorker and &1.args == %{"report" => "done"}))
      true

  ## Streamed batches

  A crawler that discovers links while it runs opens the batch first, appends
  each page of children, and closes when discovery ends. The parent stays
  `:running` until `close/1`, so the continuation cannot start while children
  are still being appended.

      iex> {:ok, parent} = Kathikon.insert(MyApp.ImportWorker, %{})
      iex> {:ok, parent} = Kathikon.claim(parent.id)
      iex> {:ok, batch} = Kathikon.Batch.open(parent.id, on_complete: {MyApp.ReduceWorker, %{}})
      iex> {:ok, %{inserted: 2}} =
      ...>   Kathikon.Batch.append(batch.batch_id, [
      ...>     {MyApp.EmailWorker, %{"to" => "a@example.com"}, []},
      ...>     {MyApp.EmailWorker, %{"to" => "b@example.com"}, []}
      ...>   ])
      iex> {:ok, %{inserted: 1}} =
      ...>   Kathikon.Batch.append(batch.batch_id, [%{worker: MyApp.EmailWorker, args: %{"to" => "c@example.com"}}])
      iex> {:ok, loading} = Kathikon.Batch.status(batch.batch_id)
      iex> {loading.status, loading.expected_count}
      {:loading, 3}
      iex> :ok = Kathikon.Batch.close(batch.batch_id)
      iex> {:ok, waiting} = Kathikon.fetch(parent.id)
      iex> waiting.state
      :waiting_for_children
      iex> Kathikon.Batch.append(batch.batch_id, [{MyApp.EmailWorker, %{}, []}])
      {:error, :closed}

  ## Telemetry

    * `[:kathikon, :batch, :started]` on `close/1`, with measurement `%{children: n}`
      and metadata `%{batch_id: id, parent_job_id: id}`.
    * `[:kathikon, :batch, :completed]` when the policy is met, with measurement
      `%{success_count: n}` and the same metadata.

  No event is emitted when a batch fails.

  ## Limits

  Batch functions change the parent job but do not change how the dispatcher
  treats it. If a worker calls `start/3` or `close/1` from inside its own
  `perform/1` and then returns, the dispatcher completes the parent at that
  point, before the children finish. Run the batch calls from a process that
  keeps the parent `:running` until the children are done, for example a job
  claimed with `Kathikon.claim/2`.

  Both built-in storage backends (Mnesia and Ecto) store batches. See
  `docs/batches.md`.
  """

  alias Kathikon.{Job, Storage, Telemetry}

  @typedoc """
  A policy that decides whether a finished batch succeeded.

    * `:all_succeeded`: every child completed (default).
    * `{:at_least, n}`: at least `n` children completed. `n` is a non-negative integer.
    * `:allow_partial`: at least one child completed.

  Examples: `:all_succeeded`, `{:at_least, 8}`, `:allow_partial`.
  """
  @type success_policy :: :all_succeeded | {:at_least, non_neg_integer()} | :allow_partial

  @typedoc """
  The continuation run when a batch succeeds, as `{worker, args}`.

  `worker` is a `Kathikon.Worker` module. `args` is the map passed to
  `Kathikon.insert/3` (`nil` is treated as `%{}`). The job is inserted into the
  `:default` queue with default options.

  Example: `{MyApp.ReduceWorker, %{"report" => "daily"}}`.
  """
  @type on_complete :: {module(), map()}

  @typedoc """
  Describes one child job to create.

  Two forms are accepted:

    * `{worker, args, opts}`: `worker` is a `Kathikon.Worker` module, `args` a map
      (`nil` becomes `%{}`) and `opts` a keyword list accepted by `Kathikon.Job.build/3`
      (for example `:queue`, `:priority`, `:max_attempts`, `:id`, `:schedule_in`).
      `:queue` defaults to the batch queue. The `:parent_job_id` and `:batch_id`
      options are always set by the batch.
    * `%{worker: worker, args: args}`: a map with the optional keys `:args`
      (default `%{}`), `:queue` (default: the batch queue) and `:max_attempts`
      (default: the configured `:max_attempts`). Other keys are ignored.

  A value of any other shape raises `FunctionClauseError` in `append/3`.

  Examples: `{MyApp.EmailWorker, %{"to" => "a@example.com"}, [queue: :default]}`
  and `%{worker: MyApp.EmailWorker, args: %{"to" => "a@example.com"}, queue: :default}`.
  """
  @type child_spec :: {module(), map() | nil, keyword()} | map()

  @typedoc """
  The state of a batch.

    * `:loading`: open, accepting `append/3`.
    * `:running`: closed, waiting for children.
    * `:completed`: finished and the policy was met.
    * `:failed`: finished and the policy was not met.
  """
  @type batch_status :: :loading | :running | :completed | :failed

  @typedoc """
  A batch record, as a plain map.

  Fields:

    * `:batch_id`: unique id (16 hexadecimal characters).
    * `:parent_job_id`: id of the parent job.
    * `:status`: see `t:batch_status/0`.
    * `:success_policy`: see `t:success_policy/0`. Default `:all_succeeded`.
    * `:on_complete`: see `t:on_complete/0`, or `nil` (default) for no continuation.
    * `:queue`: default queue for children. Default: the parent's queue.
    * `:child_job_ids`: ids of all children appended so far, in insertion order.
    * `:expected_count`: number of children appended. Fixed when the batch closes.
    * `:pending_count`: children appended that have not finished.
    * `:success_count`: children that finished `:completed`.
    * `:failure_count`: children that finished `:failed`, `:dead` or `:discarded`.
    * `:cancelled_count`: children that finished `:cancelled`.
    * `:created_at`: when the batch was opened.
    * `:completed_at`: when the batch reached `:completed` or `:failed`, else `nil`.
    * `:metadata`: free-form map. Always `%{}` when created by this module.

  Example:

      %{
        batch_id: "9f2c4a7e1b3d5f60",
        parent_job_id: "5b0c7f1e8a2d4c36b9e1f07a3d5c8e24",
        status: :running,
        success_policy: :all_succeeded,
        on_complete: {MyApp.ReduceWorker, %{}},
        queue: :default,
        child_job_ids: ["a1", "b2"],
        expected_count: 2,
        pending_count: 1,
        success_count: 1,
        failure_count: 0,
        cancelled_count: 0,
        created_at: ~U[2026-01-15 09:30:00Z],
        completed_at: nil,
        metadata: %{}
      }
  """
  @type batch :: %{
          batch_id: String.t(),
          parent_job_id: String.t(),
          status: batch_status(),
          success_policy: success_policy(),
          on_complete: on_complete() | nil,
          queue: atom(),
          child_job_ids: [String.t()],
          expected_count: non_neg_integer(),
          pending_count: non_neg_integer(),
          success_count: non_neg_integer(),
          failure_count: non_neg_integer(),
          cancelled_count: non_neg_integer(),
          created_at: DateTime.t(),
          completed_at: DateTime.t() | nil,
          metadata: map()
        }

  @typedoc """
  The summary of one child job, returned by `results/1`.

    * `:job_id`: the child job id.
    * `:state`: the child's current job state.
    * `:result`: the stored result for a completed child, else `nil`.
    * `:error`: the last error of the child as a string, or `nil`.

  Example: `%{job_id: "a1", state: :completed, result: %{rows: 3}, error: nil}`.
  """
  @type child_result :: %{
          job_id: String.t(),
          state: atom(),
          result: term(),
          error: String.t() | nil
        }

  @doc """
  Opens a batch for `parent_job_id`, appends `child_specs`, and closes it.

  This is `open/2`, one `append/3` and `close/1` in sequence. Use it when the
  full list of children is known. Use `open/2` and `append/3` to stream
  children instead, since `start/3` needs the whole list in memory.

  ## Arguments

    * `parent_job_id` - id of a job in the `:running` state (`t:String.t/0`).
    * `child_specs` - a list of `t:child_spec/0`. An empty list is allowed.
    * `opts` - options, below.

  ## Options

    * `:on_complete` - `t:on_complete/0`. Default `nil` (no continuation).
    * `:success_policy` - `t:success_policy/0`. Default `:all_succeeded`.
    * `:queue` - default queue for children. Default: the parent's queue.
    * `:chunk_size` - children written per storage transaction. Positive integer.
      Default: the configured insert chunk size.
    * `:history` - `true` to record an `:inserted` history event per child. Default `false`.
    * `:on_error` - `:abort` or `:continue`. Default `:abort`, which rolls back the
      failing chunk and returns the error. With `:continue`, failing children are
      skipped and any skipped child makes `start/3` return `{:error, errors}`.

  ## Returns

    * `{:ok, batch}` - the batch after closing, a `t:batch/0` with status `:running`,
      or `:completed` or `:failed` when the batch was already decided (for example
      for an empty list).
    * `{:error, :not_found}` - the parent job does not exist.
    * `{:error, {:invalid_state, state}}` - the parent is not `:running`.
    * `{:error, {:invalid_chunk_size, value}}` - `:chunk_size` is not a positive integer.
    * `{:error, {:already_exists, job_id}}` - a child spec used an `:id` that is already stored.
    * `{:error, [{index, reason}]}` - only with `on_error: :continue`: the children at those
      indexes were not inserted.

  When an error is returned after the batch was opened, the batch stays
  `:loading` and the parent stays `:running`. The batch id is not returned, so
  use `open/2` and `append/3` when you need to recover.

  ## Raises

  `FunctionClauseError` when `child_specs` is not a list, or a spec has an
  unsupported shape.

  ## Examples

      iex> {:ok, parent} = Kathikon.insert(MyApp.ImportWorker, %{})
      iex> {:ok, parent} = Kathikon.claim(parent.id)
      iex> {:ok, batch} =
      ...>   Kathikon.Batch.start(
      ...>     parent.id,
      ...>     [
      ...>       {MyApp.EmailWorker, %{"to" => "a@example.com"}, []},
      ...>       {MyApp.EmailWorker, %{"to" => "b@example.com"}, [queue: :priority]}
      ...>     ],
      ...>     on_complete: {MyApp.ReduceWorker, %{}},
      ...>     success_policy: {:at_least, 1}
      ...>   )
      iex> {batch.status, batch.success_policy, batch.expected_count}
      {:running, {:at_least, 1}, 2}
      iex> {:ok, parent} = Kathikon.fetch(parent.id)
      iex> parent.state
      :waiting_for_children
      iex> Kathikon.Batch.start("missing", [])
      {:error, :not_found}
  """
  @spec start(String.t(), [child_spec()], keyword()) :: {:ok, batch()} | {:error, term()}
  def start(parent_job_id, child_specs, opts \\ []) when is_list(child_specs) do
    append_opts = Keyword.put_new(opts, :on_error, :abort)

    with {:ok, opened} <- open(parent_job_id, opts),
         {:ok, result} <- append(opened.batch_id, child_specs, append_opts),
         :ok <- require_clean_append(result),
         :ok <- close(opened.batch_id) do
      status(opened.batch_id)
    end
  end

  @doc """
  Opens a batch for a running parent job and leaves the parent `:running`.

  Add children with `append/3` and seal the batch with `close/1`. The parent
  waits for its children only after `close/1`.

  ## Arguments

    * `parent_job_id` - id of a job in the `:running` state (`t:String.t/0`).
    * `opts` - options, below.

  ## Options

    * `:on_complete` - `t:on_complete/0`. Default `nil` (no continuation).
    * `:success_policy` - `t:success_policy/0`. Default `:all_succeeded`.
    * `:queue` - default queue for children. Default: the parent's queue.

  ## Returns

    * `{:ok, batch}` - a `t:batch/0` with status `:loading` and no children.
    * `{:error, :not_found}` - the parent job does not exist.
    * `{:error, {:invalid_state, state}}` - the parent is not `:running`.

  The function does not check whether the parent already has a batch. Each call
  creates a new batch.

  ## Examples

      iex> {:ok, parent} = Kathikon.insert(MyApp.ImportWorker, %{})
      iex> Kathikon.Batch.open(parent.id)
      {:error, {:invalid_state, :available}}
      iex> {:ok, parent} = Kathikon.claim(parent.id)
      iex> {:ok, batch} = Kathikon.Batch.open(parent.id, on_complete: {MyApp.ReduceWorker, %{}})
      iex> {batch.status, batch.success_policy, batch.expected_count}
      {:loading, :all_succeeded, 0}
      iex> {:ok, still_running} = Kathikon.fetch(parent.id)
      iex> still_running.state
      :running
  """
  @spec open(String.t(), keyword()) :: {:ok, batch()} | {:error, term()}
  def open(parent_job_id, opts \\ []) when is_binary(parent_job_id) and is_list(opts) do
    with {:ok, parent} <- Storage.fetch(parent_job_id) do
      now = DateTime.utc_now()

      batch_attrs = %{
        batch_id: generate_id(),
        status: :loading,
        success_count: 0,
        failure_count: 0,
        cancelled_count: 0,
        success_policy: Keyword.get(opts, :success_policy, :all_succeeded),
        on_complete: Keyword.get(opts, :on_complete),
        created_at: now,
        completed_at: nil,
        metadata: %{},
        queue: Keyword.get(opts, :queue, parent.queue),
        parent_job_id: parent_job_id,
        child_job_ids: [],
        pending_count: 0,
        expected_count: 0
      }

      Storage.open_batch(parent_job_id, batch_attrs)
    end
  end

  @doc """
  Appends child jobs to a `:loading` batch.

  Children are written in chunks. Only committed children increase
  `expected_count`. When a chunk fails, the batch and the parent stay open, so
  the caller can append the failed slice again or call `close/1`.

  ## Arguments

    * `batch_id` - id of a batch (`t:String.t/0`).
    * `child_specs` - a list of `t:child_spec/0`. An empty list is allowed.
    * `opts` - options, below.

  ## Options

    * `:chunk_size` - children written per storage transaction. Positive integer.
      Default: the configured insert chunk size.
    * `:history` - `true` to record an `:inserted` history event per child. Default `false`.
    * `:on_error` - `:continue` or `:abort`. Default `:continue`: a child that cannot be
      inserted is reported in `errors` and the rest are inserted. With `:abort`, the
      failing chunk is rolled back and `{:error, reason}` is returned, while earlier
      chunks stay committed.

  The queue of each distinct child queue is started if it is not running.

  ## Returns

    * `{:ok, %{inserted: n, ids: ids, errors: errors}}` - `n` is the number of children
      inserted, `ids` their job ids, and `errors` a list of `{index, reason}` for
      children that were skipped. `index` is the position in `child_specs`. A reason is
      `{:already_exists, job_id}` when the child spec set an `:id` that is already stored.
    * `{:error, :not_found}` - the batch does not exist.
    * `{:error, :closed}` - the batch is no longer `:loading`.
    * `{:error, {:invalid_chunk_size, value}}` - `:chunk_size` is not a positive integer.
    * `{:error, {:already_exists, job_id}}` - only with `on_error: :abort`.

  ## Raises

  `FunctionClauseError` when `child_specs` is not a list, or a spec has an
  unsupported shape (see `t:child_spec/0`).

  ## Examples

      iex> {:ok, parent} = Kathikon.insert(MyApp.ImportWorker, %{})
      iex> {:ok, parent} = Kathikon.claim(parent.id)
      iex> {:ok, batch} = Kathikon.Batch.open(parent.id)
      iex> {:ok, %{inserted: 2, errors: [], ids: ids}} =
      ...>   Kathikon.Batch.append(batch.batch_id, [
      ...>     {MyApp.EmailWorker, %{"to" => "a@example.com"}, []},
      ...>     {MyApp.EmailWorker, %{"to" => "b@example.com"}, [queue: :priority]}
      ...>   ])
      iex> length(ids)
      2
      iex> {:ok, loading} = Kathikon.Batch.status(batch.batch_id)
      iex> {loading.expected_count, loading.pending_count}
      {2, 2}
      iex> {:ok, %{inserted: 1, errors: [{1, {:already_exists, "fixed-id"}}]}} =
      ...>   Kathikon.Batch.append(batch.batch_id, [
      ...>     {MyApp.EmailWorker, %{}, [id: "fixed-id"]},
      ...>     {MyApp.EmailWorker, %{}, [id: "fixed-id"]}
      ...>   ])
      iex> Kathikon.Batch.append(batch.batch_id, [{MyApp.EmailWorker, %{}, []}], chunk_size: 0)
      {:error, {:invalid_chunk_size, 0}}
      iex> :ok = Kathikon.Batch.close(batch.batch_id)
      iex> Kathikon.Batch.append(batch.batch_id, [{MyApp.EmailWorker, %{}, []}])
      {:error, :closed}
      iex> Kathikon.Batch.append("missing", [])
      {:error, :not_found}
  """
  @spec append(String.t(), [child_spec()], keyword()) ::
          {:ok,
           %{
             inserted: non_neg_integer(),
             ids: [String.t()],
             errors: [{non_neg_integer(), term()}]
           }}
          | {:error, term()}
  def append(batch_id, child_specs, opts \\ []) when is_list(child_specs) and is_list(opts) do
    with {:ok, batch} <- status(batch_id) do
      if batch.status == :loading do
        append_loading(batch, child_specs, opts)
      else
        {:error, :closed}
      end
    end
  end

  @doc """
  Seals a batch. The parent moves to `:waiting_for_children`.

  The batch becomes `:running` and `append/3` fails from now on. The
  continuation runs when the number of finished children equals the sealed
  `expected_count`. When every child already finished, or there are no
  children, the batch is decided inside this call.

  ## Arguments

    * `batch_id` - id of a `:loading` batch (`t:String.t/0`).

  ## Returns

    * `:ok` - the batch is sealed.
    * `{:error, :not_found}` - the batch does not exist.
    * `{:error, :closed}` - the batch was already closed.
    * `{:error, {:invalid_state, state}}` - the parent is not `:running`.

  ## Examples

      iex> {:ok, parent} = Kathikon.insert(MyApp.ImportWorker, %{})
      iex> {:ok, parent} = Kathikon.claim(parent.id)
      iex> {:ok, batch} = Kathikon.Batch.open(parent.id)
      iex> {:ok, _} = Kathikon.Batch.append(batch.batch_id, [{MyApp.EmailWorker, %{}, []}])
      iex> Kathikon.Batch.close(batch.batch_id)
      :ok
      iex> {:ok, sealed} = Kathikon.Batch.status(batch.batch_id)
      iex> sealed.status
      :running
      iex> Kathikon.Batch.close(batch.batch_id)
      {:error, :closed}
      iex> Kathikon.Batch.close("missing")
      {:error, :not_found}
  """
  @spec close(String.t()) :: :ok | {:error, term()}
  def close(batch_id) when is_binary(batch_id) do
    case Storage.close_batch(batch_id) do
      {:ok, :pending, batch} ->
        emit_started(batch)
        :ok

      {:ok, :complete, batch, parent} ->
        emit_started(batch)
        _ = complete_batch(batch, parent)
        :ok

      {:ok, :fail, batch, parent} ->
        emit_started(batch)
        :ok = fail_batch(batch, parent)

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  Returns the current record of a batch.

  ## Arguments

    * `batch_id` - id of a batch (`t:String.t/0`).

  ## Returns

    * `{:ok, batch}` - a `t:batch/0`.
    * `{:error, :not_found}` - the batch does not exist.

  ## Examples

      iex> {:ok, parent} = Kathikon.insert(MyApp.ImportWorker, %{})
      iex> {:ok, parent} = Kathikon.claim(parent.id)
      iex> {:ok, batch} = Kathikon.Batch.start(parent.id, [{MyApp.EmailWorker, %{}, []}])
      iex> {:ok, current} = Kathikon.Batch.status(batch.batch_id)
      iex> {current.status, current.pending_count, current.success_count}
      {:running, 1, 0}
      iex> Kathikon.Batch.status("missing")
      {:error, :not_found}
  """
  @spec status(String.t()) :: {:ok, batch()} | {:error, :not_found}
  def status(batch_id) do
    case Storage.fetch_batch(batch_id) do
      {:ok, batch} -> {:ok, batch}
      {:error, :not_found} -> {:error, :not_found}
    end
  end

  @doc """
  Lists the ids of the child jobs of a batch, in insertion order.

  ## Arguments

    * `batch_id` - id of a batch (`t:String.t/0`).

  ## Returns

    * `{:ok, ids}` - a list of job ids. Empty until `append/3` adds children.
    * `{:error, :not_found}` - the batch does not exist.

  ## Examples

      iex> {:ok, parent} = Kathikon.insert(MyApp.ImportWorker, %{})
      iex> {:ok, parent} = Kathikon.claim(parent.id)
      iex> {:ok, batch} = Kathikon.Batch.open(parent.id)
      iex> Kathikon.Batch.children(batch.batch_id)
      {:ok, []}
      iex> {:ok, %{ids: ids}} = Kathikon.Batch.append(batch.batch_id, [{MyApp.EmailWorker, %{}, []}])
      iex> {:ok, ids} == Kathikon.Batch.children(batch.batch_id)
      true
      iex> Kathikon.Batch.children("missing")
      {:error, :not_found}
  """
  @spec children(String.t()) :: {:ok, [String.t()]} | {:error, :not_found}
  def children(batch_id) do
    with {:ok, batch} <- status(batch_id) do
      {:ok, batch.child_job_ids}
    end
  end

  @doc """
  Returns the state, result and last error of every child job of a batch.

  Children in any state are included, not only completed ones. Filter on
  `:state` to select a subset.

  ## Arguments

    * `batch_id` - id of a batch (`t:String.t/0`).

  ## Returns

    * `{:ok, results}` - a list of `t:child_result/0`, in insertion order.
    * `{:error, :not_found}` - the batch does not exist.

  ## Raises

  `MatchError` when a child job was deleted from storage, for example purged.

  ## Examples

      iex> {:ok, parent} = Kathikon.insert(MyApp.ImportWorker, %{})
      iex> {:ok, parent} = Kathikon.claim(parent.id)
      iex> {:ok, batch} = Kathikon.Batch.start(parent.id, [{MyApp.ReportWorker, %{}, []}])
      iex> {:ok, [child]} = Kathikon.Batch.results(batch.batch_id)
      iex> {child.state, child.result, child.error}
      {:available, nil, nil}
      iex> {:ok, _running} = Kathikon.claim(child.job_id)
      iex> {:ok, _done} = Kathikon.Storage.complete_job(child.job_id, %{rows: 3}, %{attempt: 1})
      iex> {:ok, [done]} = Kathikon.Batch.results(batch.batch_id)
      iex> {done.state, done.result}
      {:completed, %{rows: 3}}
      iex> Kathikon.Batch.results("missing")
      {:error, :not_found}
  """
  @spec results(String.t()) :: {:ok, [child_result()]} | {:error, :not_found}
  def results(batch_id) do
    with {:ok, batch} <- status(batch_id),
         {:ok, jobs} <- fetch_child_jobs(batch.child_job_ids) do
      results =
        Enum.map(jobs, fn job ->
          %{job_id: job.id, state: job.state, result: job.result, error: job.last_error}
        end)

      {:ok, results}
    end
  end

  @doc """
  Retries the children of a batch that are `:failed`, `:dead` or `:retryable`.

  Each retried child moves to `:available`. The batch counters change by the
  number of children retried: `pending_count` increases, `failure_count`
  decreases (not below zero) and the batch status is set to `:running`, also
  when no child was retried. The parent job is not changed.

  ## Arguments

    * `batch_id` - id of a batch (`t:String.t/0`).

  ## Returns

    * `{:ok, jobs}` - the retried `t:Kathikon.Job.t/0` structs. Empty when no child
      is in a retryable state.
    * `{:error, :not_found}` - the batch does not exist.

  ## Raises

  `MatchError` when retrying a child is rejected. The storage state machine
  does not allow `:failed` or `:dead` jobs to move back to `:available`, so a
  child in those states raises `{:error, {:invalid_transition, state, :available}}`.
  In practice the function succeeds for `:retryable` children. Use
  `Kathikon.rerun/2` to run a dead child again.

  ## Examples

      iex> {:ok, parent} = Kathikon.insert(MyApp.ImportWorker, %{})
      iex> {:ok, parent} = Kathikon.claim(parent.id)
      iex> {:ok, batch} = Kathikon.Batch.start(parent.id, [{MyApp.FlakyWorker, %{}, [max_attempts: 3]}])
      iex> Kathikon.Batch.retry_failed(batch.batch_id)
      {:ok, []}
      iex> {:ok, [child_id]} = Kathikon.Batch.children(batch.batch_id)
      iex> {:ok, _running} = Kathikon.claim(child_id)
      iex> {:ok, failed} = Kathikon.Storage.fail_job(child_id, :timeout, %{attempt: 1})
      iex> failed.state
      :retryable
      iex> {:ok, [retried]} = Kathikon.Batch.retry_failed(batch.batch_id)
      iex> retried.state
      :available
      iex> Kathikon.Batch.retry_failed("missing")
      {:error, :not_found}
  """
  @spec retry_failed(String.t()) :: {:ok, [Job.t()]} | {:error, :not_found}
  def retry_failed(batch_id) do
    with {:ok, batch} <- status(batch_id),
         {:ok, jobs} <- fetch_child_jobs(batch.child_job_ids) do
      retried =
        jobs
        |> Enum.filter(&(&1.state in [:failed, :dead, :retryable]))
        |> Enum.map(fn job ->
          {:ok, retried} = Storage.retry_job(job.id, [])
          retried
        end)

      updated = %{
        batch
        | pending_count: batch.pending_count + length(retried),
          failure_count: max(0, batch.failure_count - length(retried)),
          status: :running
      }

      {:ok, _} = Storage.write_batch(updated)
      {:ok, retried}
    end
  end

  @doc """
  Records that a child job finished, and settles the batch when it was the last one.

  The dispatcher calls this after every job it runs. Call it yourself only when
  you finish children outside a dispatcher, for example after `Kathikon.claim/2`
  and a manual completion through the storage backend. Call it once per
  finished child: a second call for the same child is counted again.

  The child's state decides which counter changes: `:completed` adds a success,
  `:failed`, `:dead` and `:discarded` add a failure, `:cancelled` adds a
  cancellation, and any other state changes no counter. A job without a
  `:batch_id`, a batch that is not `:loading` or `:running`, and a batch with
  no pending children are ignored. While the batch is still `:loading` the
  counters change but the batch is not settled.

  When the last pending child finishes on a closed batch, the success policy
  decides: on success the parent completes and the `:on_complete` job is
  inserted, on failure the parent fails with `:batch_failed`.

  ## Arguments

    * `child_job` - the finished `t:Kathikon.Job.t/0`, with `:batch_id` set.

  ## Returns

  `:ok`. The function does not report errors to the caller.

  ## Examples

      iex> {:ok, parent} = Kathikon.insert(MyApp.ImportWorker, %{})
      iex> {:ok, parent} = Kathikon.claim(parent.id)
      iex> {:ok, batch} = Kathikon.Batch.start(parent.id, [{MyApp.EmailWorker, %{}, []}])
      iex> {:ok, [child_id]} = Kathikon.Batch.children(batch.batch_id)
      iex> {:ok, _running} = Kathikon.claim(child_id)
      iex> {:ok, done} = Kathikon.Storage.complete_job(child_id, :ok, %{attempt: 1})
      iex> Kathikon.Batch.handle_child_finished(done)
      :ok
      iex> {:ok, settled} = Kathikon.Batch.status(batch.batch_id)
      iex> {settled.status, settled.success_count, settled.pending_count}
      {:completed, 1, 0}
      iex> Kathikon.Batch.handle_child_finished(%{done | batch_id: nil})
      :ok
  """
  @spec handle_child_finished(Job.t()) :: :ok
  def handle_child_finished(child_job) do
    case Storage.record_batch_child_finished(child_job) do
      {:ok, :ignored} -> :ok
      {:ok, :already_finished} -> :ok
      {:ok, :pending, _batch} -> :ok
      {:ok, :complete, batch, parent} -> complete_batch(batch, parent)
      {:ok, :fail, batch, parent} -> fail_batch(batch, parent)
      _ -> :ok
    end
  end

  defp append_loading(batch, child_specs, opts) do
    jobs =
      Enum.map(child_specs, fn spec ->
        {worker, args, child_opts} = normalize_spec(spec, batch.queue)

        Job.build(
          worker,
          args,
          Keyword.merge(child_opts, parent_job_id: batch.parent_job_id, batch_id: batch.batch_id)
        )
      end)

    storage_opts =
      opts
      |> Keyword.take([:chunk_size, :history, :on_error])
      |> Keyword.put(:batch_id, batch.batch_id)

    with :ok <- ensure_queues(jobs),
         {:ok, result} <- Storage.insert_jobs(jobs, storage_opts) do
      _ = record_appended_fallback(batch.batch_id, result.ids)
      {:ok, %{inserted: length(result.ids), ids: result.ids, errors: result.errors}}
    end
  end

  defp record_appended_fallback(_batch_id, []), do: :ok

  defp record_appended_fallback(batch_id, ids) do
    if function_exported?(Storage.backend(), :insert_jobs, 2) do
      :ok
    else
      {:ok, _} = Storage.record_batch_appended(batch_id, ids)
      :ok
    end
  end

  defp ensure_queues(jobs) do
    jobs
    |> Enum.map(& &1.queue)
    |> Enum.uniq()
    |> Enum.each(fn queue -> :ok = Kathikon.Queue.ensure_started(queue) end)

    :ok
  end

  defp require_clean_append(%{errors: []}), do: :ok
  defp require_clean_append(%{errors: errors}), do: {:error, errors}

  defp emit_started(batch) do
    Telemetry.event([:batch, :started], %{children: length(batch.child_job_ids)}, %{
      batch_id: batch.batch_id,
      parent_job_id: batch.parent_job_id
    })
  end

  defp complete_batch(batch, parent) do
    now = DateTime.utc_now()

    {:ok, _} =
      Storage.complete_job(parent.id, %{batch_id: batch.batch_id}, %{
        batch_id: batch.batch_id
      })

    completed_batch = %{batch | status: :completed, completed_at: now}
    {:ok, _} = Storage.write_batch(completed_batch)

    _ = enqueue_continuation(batch)

    Telemetry.event([:batch, :completed], %{success_count: batch.success_count}, %{
      batch_id: batch.batch_id,
      parent_job_id: parent.id
    })

    _ =
      Storage.insert_history_event(parent.id, %{
        id: generate_id(),
        job_id: parent.id,
        event: :batch_completed,
        from_state: :waiting_for_children,
        to_state: :completed,
        metadata: %{batch_id: batch.batch_id},
        inserted_at: now
      })
  end

  defp fail_batch(batch, parent) do
    {:ok, _} =
      Storage.fail_job(parent.id, :batch_failed, %{
        batch_id: batch.batch_id,
        attempt: parent.max_attempts
      })

    failed_batch = %{batch | status: :failed, completed_at: DateTime.utc_now()}
    {:ok, _} = Storage.write_batch(failed_batch)
    :ok
  end

  defp enqueue_continuation(%{on_complete: {worker, args}}) when is_atom(worker) do
    Kathikon.insert(worker, args)
  end

  defp enqueue_continuation(_), do: :ok

  defp fetch_child_jobs(ids) do
    jobs =
      Enum.map(ids, fn id ->
        {:ok, job} = Storage.fetch(id)
        job
      end)

    {:ok, jobs}
  end

  defp normalize_spec({worker, args, opts}, default_queue) do
    {worker, args || %{}, Keyword.put_new(opts || [], :queue, default_queue)}
  end

  defp normalize_spec(%{worker: worker} = spec, default_queue) do
    {
      worker,
      Map.get(spec, :args, %{}),
      [
        queue: Map.get(spec, :queue, default_queue),
        max_attempts: Map.get(spec, :max_attempts, Kathikon.Config.max_attempts())
      ]
    }
  end

  defp generate_id do
    Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
  end
end
