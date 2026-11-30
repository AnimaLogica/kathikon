defmodule Kathikon.Storage.Mnesia do
  @moduledoc """
  Mnesia implementation of `Kathikon.Storage`. This is the default backend.

  Use it for a single node that wants no database and no migration. The tables live in
  the Mnesia instance of the node that runs Kathikon, so another VM (a `mix run`
  script, a second release) does not see the jobs. For a queue that several nodes or
  processes share, use `Kathikon.Storage.Ecto`.

  The module implements every callback of `Kathikon.Storage`, optional ones included.
  Functions that implement callbacks take their documentation from the callback.

  ## Configuration

      config :kathikon, mnesia_copies: :auto

    * `:mnesia_copies` - where the tables are stored. `:ram` keeps them in memory only.
      `:disc` keeps them in memory and on disc (`disc_copies`) in the Mnesia
      directory of the node. `:auto` (the default) picks `:ram` on `nonode@nohost` and
      on a node whose name contains `livebook`, and `:disc` on any other node. Any
      other value raises `ArgumentError`. See `Kathikon.Config.mnesia_copies/0`.
    * `:storage_backend` - not needed. `Kathikon.Storage.Mnesia` is the default.
    * `:mnesia_context` - a module that implements `Kathikon.Storage.Mnesia.Context`,
      used by tests to replace the transaction boundary.

  `setup/0` creates the schema (for `:disc`) and the tables, and waits up to five
  seconds for them to load. With `:disc` it stops Mnesia when it is running, creates
  the schema if needed, and starts Mnesia again, so call it before other code uses
  Mnesia. The application calls it at start.

  Changing `:mnesia_copies` between runs is destructive: `setup/0` deletes and
  recreates every table whose copy type on this node does not match the setting, and
  the stored jobs are lost. `reset!/0` deletes and recreates all tables, and with
  `:disc` it also deletes the schema.

  ## Tables and record layout

  Every table holds an opaque payload next to its key. The payload is the term
  serialized with `:erlang.term_to_binary/1` and read back with
  `:erlang.binary_to_term/2` and the `:safe` option, so atoms, tuples and structs
  survive.

  | Table | Type | Record |
  |-------|------|--------|
  | `:kathikon_jobs` | `:ordered_set` | `{:kathikon_jobs, id, payload}`, the payload is the `%Kathikon.Job{}` |
  | `:kathikon_history` | `:ordered_set` | `{:kathikon_history, event_id, job_id, payload}`, the payload is the history event map |
  | `:kathikon_batches` | `:ordered_set` | `{:kathikon_batches, batch_id, payload}`, the payload is the batch map |
  | `:kathikon_schedules` | `:ordered_set` | `{:kathikon_schedules, id, payload}`, the payload is the schedule map |
  | `:kathikon_unique` | `:bag`, index on `:job_id` | `{:kathikon_unique, fingerprint, job_id}` |

  Only the key is queryable. Selecting jobs by queue or state, and reading the history
  of one job, scan the whole table.

  ## Transactions

  Every callback that reads or writes runs in one Mnesia transaction, through
  `Kathikon.Storage.Mnesia.Context.transaction/1` (`:mnesia.transaction/1` by default).
  A job write and its history event commit together. A claim selects the due jobs and
  marks them claimed in one transaction, so two concurrent claimers on the node never
  receive the same job. Mnesia restarts a transaction when it conflicts with another,
  so the code inside a transaction has no side effects.

  A transaction is aborted with `Kathikon.Storage.Mnesia.Context.abort/1`. The backend
  maps the outcome to the callback result: `{:atomic, value}` becomes `{:ok, value}`,
  `{:aborted, :not_found}` becomes `{:error, :not_found}`, and any other
  `{:aborted, reason}` becomes `{:error, reason}`. An exception raised inside a
  transaction aborts it and returns `{:error, {reason, stacktrace}}`.

  ## Optional callbacks

  All optional callbacks are implemented. Notes on how:

    * `insert_unique/2` and the `:unique_opts` option of `insert_jobs/2` use the
      `:kathikon_unique` table. An insert writes the job and a
      `{fingerprint, job_id}` row. A conflict check reads the rows for the fingerprint,
      skips (and removes) rows whose job no longer exists, and applies the window and
      state rules. Rows stay after a job finishes, so a completed job keeps blocking
      duplicates. `delete/1` removes the rows of the job.
    * `insert_jobs/2` writes one transaction per chunk of `:chunk_size` jobs.
    * `list_jobs_page/1` filters and sorts in memory inside one transaction. It sorts
      by `inserted_at` (falling back to `available_at`).
    * `claim_available_jobs/3`, `claim_and_start_available_jobs/3` and `promote_scheduled/1`
      scan the jobs table. Claims order by priority, then `available_at`.
    * `promote_scheduled/1` has no per-call limit.
    * Batches and schedules are stored as one payload each, keyed by id.

  ## Examples

  The tables and their record layout:

      iex> :mnesia.table_info(:kathikon_jobs, :attributes)
      [:id, :payload]
      iex> :mnesia.table_info(:kathikon_unique, :type)
      :bag

  A job is one row. The payload decodes to the job struct:

      iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{"to" => "a@b.com"}, [])
      iex> {:ok, stored} = Kathikon.Storage.Mnesia.insert(job)
      iex> stored.state
      :available
      iex> {:atomic, [{:kathikon_jobs, id, payload}]} =
      ...>   :mnesia.transaction(fn -> :mnesia.read(:kathikon_jobs, job.id) end)
      iex> {id == job.id, :erlang.binary_to_term(payload).worker}
      {true, MyApp.EmailWorker}
  """

  @behaviour Kathikon.Storage

  alias Kathikon.{History, Job, Job.StateMachine, Unique}
  alias Kathikon.Storage.Mnesia.Context

  @dialyzer {:no_return, abort: 1}

  @tables [
    :kathikon_jobs,
    :kathikon_history,
    :kathikon_batches,
    :kathikon_schedules,
    :kathikon_unique
  ]
  @jobs :kathikon_jobs
  @history :kathikon_history
  @batches :kathikon_batches
  @schedules :kathikon_schedules
  @unique :kathikon_unique

  @impl true
  def setup do
    _ = ensure_schema()
    _ = ensure_tables()
    :ok
  end

  @impl true
  def clear_jobs! do
    Enum.each(@tables, fn table ->
      if table_exists?(table), do: _ = :mnesia.clear_table(table)
    end)

    :ok
  end

  @impl true
  def reset! do
    copies = Kathikon.Config.mnesia_copies()

    with_mnesia_for_reset(fn -> delete_existing_tables() end)

    if copies == :disc do
      _ = stop_mnesia()
      _ = delete_schema_if_present()
    end

    setup()
  end

  @impl true
  def insert(%Job{} = job) do
    insert_job(job)
    |> case do
      {:ok, id} -> fetch(id)
      other -> other
    end
  end

  @impl true
  def insert_unique(%Job{} = job, unique) when is_map(unique) do
    transaction(fn ->
      case find_unique_conflict(unique) do
        {:conflict, existing} ->
          resolve_unique_conflict(existing, unique)

        :none ->
          write_unique_job!(job, unique)
      end
    end)
    |> normalize_transaction()
  end

  @impl true
  def insert_job(%Job{} = job) do
    transaction(fn ->
      case read_job(job.id) do
        nil ->
          job = Job.normalize(job)

          _ =
            commit_job_with_history!(
              job,
              job.id,
              :inserted,
              nil,
              job.state,
              %{queue: job.queue}
            )

          job.id

        _ ->
          abort({:already_exists, job.id})
      end
    end)
    |> normalize_transaction()
  end

  def insert_job(job) when is_map(job) do
    job
    |> map_to_job()
    |> insert_job()
  end

  @impl true
  def update(%Job{} = job) do
    transaction(fn ->
      case read_job(job.id) do
        nil -> abort({:not_found, job.id})
        _ -> _ = write_job(Job.normalize(job))
      end
    end)
    |> normalize_transaction()
  end

  @impl true
  def update_job(id, changes) when is_map(changes) do
    transaction(fn ->
      case read_job(id) do
        nil -> abort(:not_found)
        job -> apply_job_changes(job, changes)
      end
    end)
    |> normalize_transaction()
  end

  @impl true
  def fetch(id), do: get_job(id)

  @impl true
  def get_job(id) do
    transaction(fn ->
      case read_job(id) do
        nil -> abort(:not_found)
        job -> job
      end
    end)
    |> normalize_transaction()
  end

  @impl true
  def claim(queue, now) do
    claimant = default_claimant()

    case claim_available_jobs(queue, 1, claimant) do
      {:ok, [job | _]} ->
        case start_job(job, claimant, now) do
          {:ok, running} -> {:ok, running}
          {:error, reason} -> {:error, reason}
        end

      {:ok, []} ->
        :not_found

      {:error, reason} ->
        {:error, reason}
    end
  end

  @impl true
  def claim_job(job_id, claimant) do
    now = DateTime.utc_now()

    transaction(fn ->
      case read_job(job_id) do
        nil -> abort(:not_found)
        %{state: :claimed} = job -> resolve_claimed_job(job, claimant)
        job -> claim_available_job(job_id, job, claimant, now)
      end
    end)
    |> normalize_claim_transaction()
  end

  @impl true
  def claim_available_jobs(queue, limit, claimant) when limit > 0 do
    now = DateTime.utc_now()

    transaction(fn ->
      all_jobs()
      |> Enum.filter(fn job -> job.queue == queue and Job.claimable?(job, now) end)
      |> sort_claimable()
      |> Enum.take(limit)
      |> Enum.map(fn job ->
        write_claimed_job(job.id, job, claimant, now)
      end)
    end)
    |> normalize_transaction()
  end

  @impl true
  def claim_and_start_available_jobs(queue, limit, claimant) when limit > 0 do
    now = DateTime.utc_now()

    transaction(fn ->
      all_jobs()
      |> Enum.filter(fn job -> job.queue == queue and Job.claimable?(job, now) end)
      |> sort_claimable()
      |> Enum.take(limit)
      |> Enum.map(fn job ->
        claimed = write_claimed_job(job.id, job, claimant, now)
        start_claimed_job!(claimed, claimant, now)
      end)
    end)
    |> normalize_transaction()
  end

  @impl true
  def defer_job(job_id, scheduled_at, metadata) do
    transaction(fn ->
      job = fetch_job!(job_id)
      from = job.state

      if from != :running do
        abort({:invalid_state, from})
      end

      deferred =
        job
        |> Map.merge(%{
          state: :scheduled,
          scheduled_at: scheduled_at,
          available_at: scheduled_at,
          started_at: nil,
          claimed_at: nil,
          claimant: nil
        })
        |> Job.normalize()

      :ok = transition!(from, :scheduled)

      commit_job_with_history!(
        deferred,
        job_id,
        :deferred,
        from,
        :scheduled,
        metadata
      )
    end)
    |> normalize_transaction()
  end

  @impl true
  def complete_job(job_id, result, metadata) do
    now = DateTime.utc_now()

    transaction(fn ->
      job = fetch_job!(job_id)
      from = job.state

      if from not in [:running, :waiting_for_children] do
        abort({:invalid_state, from})
      end

      stored_result = if job.result_mode == :store, do: result, else: nil

      completed =
        job
        |> Map.merge(%{
          state: :completed,
          result: stored_result,
          completed_at: now,
          attempts: Map.get(metadata, :attempt, job.attempts)
        })
        |> Job.normalize()

      :ok = transition!(from, :completed)

      commit_job_with_history!(completed, job_id, :completed, from, :completed, metadata)
    end)
    |> normalize_transaction()
  end

  @impl true
  def fail_job(job_id, error, metadata) do
    now = DateTime.utc_now()
    reason = inspect_error(error)

    transaction(fn ->
      job = fetch_job!(job_id)
      from = job.state
      attempt = Map.get(metadata, :attempt, job.attempts + 1)
      error_entry = %{at: DateTime.to_iso8601(now), attempt: attempt, reason: reason}
      errors = job.errors ++ [error_entry]

      cond do
        from not in [:running, :waiting_for_children] ->
          abort({:invalid_state, from})

        attempt >= job.max_attempts ->
          failed =
            job
            |> Map.merge(%{
              state: :failed,
              attempts: attempt,
              last_error: reason,
              error: reason,
              failed_at: now,
              errors: errors
            })
            |> Job.normalize()

          :ok = transition!(from, :failed)

          _ =
            commit_job_with_history!(
              failed,
              job_id,
              :failed,
              from,
              :failed,
              Map.put(metadata, :reason, reason)
            )

          dead =
            failed
            |> Map.merge(%{state: :dead})
            |> Job.normalize()

          :ok = transition!(:failed, :dead)

          commit_job_with_history!(dead, job_id, :moved_to_dead, :failed, :dead, metadata)

        true ->
          backoff = Job.backoff_seconds(attempt)
          available_at = DateTime.add(now, backoff, :second)

          retryable =
            job
            |> Map.merge(%{
              state: :retryable,
              attempts: attempt,
              last_error: reason,
              error: reason,
              available_at: available_at,
              started_at: nil,
              claimed_at: nil,
              claimant: nil,
              errors: errors
            })
            |> Job.normalize()

          :ok = transition!(from, :retryable)

          commit_job_with_history!(
            retryable,
            job_id,
            :failed,
            from,
            :retryable,
            Map.put(metadata, :backoff, backoff)
          )
      end
    end)
    |> normalize_transaction()
  end

  @impl true
  def retry_job(job_id, opts \\ []) do
    now = DateTime.utc_now()
    schedule_in = Keyword.get(opts, :in, 0)
    available_at = DateTime.add(now, schedule_in, :second)

    transaction(fn ->
      job = fetch_job!(job_id)

      unless job.state in [:retryable, :failed, :dead] do
        abort({:invalid_state, job.state})
      end

      target = if schedule_in > 0, do: :scheduled, else: :available

      retried =
        job
        |> Map.merge(%{
          state: target,
          scheduled_at: if(target == :scheduled, do: available_at),
          available_at: available_at,
          failed_at: nil,
          started_at: nil,
          claimed_at: nil,
          claimant: nil
        })
        |> Job.normalize()

      :ok = transition!(job.state, target)

      commit_job_with_history!(
        retried,
        job_id,
        :retry_scheduled,
        job.state,
        target,
        %{in: schedule_in}
      )
    end)
    |> normalize_transaction()
  end

  @impl true
  def discard_job(job_id, reason, metadata) do
    now = DateTime.utc_now()

    transaction(fn ->
      job_id
      |> fetch_job!()
      |> discard_job_record(job_id, reason, metadata, now)
    end)
    |> normalize_transaction()
  end

  @impl true
  def cancel_job(job_id, reason, metadata) do
    now = DateTime.utc_now()

    transaction(fn ->
      job = fetch_job!(job_id)

      if job.state in [:completed, :cancelled, :discarded, :dead] do
        abort({:invalid_state, job.state})
      end

      if job.state == :running do
        abort(:running)
      end

      :ok = transition!(job.state, :cancelled)

      cancelled =
        job
        |> Map.merge(%{state: :cancelled, cancelled_at: now})
        |> Job.normalize()

      commit_job_with_history!(
        cancelled,
        job_id,
        :cancelled,
        job.state,
        :cancelled,
        Map.put(metadata, :reason, reason)
      )
    end)
    |> normalize_transaction()
  end

  @impl true
  def move_to_dead_letter(job_id, reason, metadata) do
    transaction(fn ->
      job = fetch_job!(job_id)

      unless job.state in [:failed, :running, :retryable] do
        abort({:invalid_state, job.state})
      end

      from = job.state
      if from != :failed, do: :ok = transition!(from, :failed)
      :ok = transition!(:failed, :dead)

      dead =
        job
        |> Map.merge(%{
          state: :dead,
          last_error: inspect_error(reason),
          failed_at: DateTime.utc_now()
        })
        |> Job.normalize()

      commit_job_with_history!(
        dead,
        job_id,
        :moved_to_dead,
        from,
        :dead,
        Map.put(metadata, :reason, reason)
      )
    end)
    |> normalize_transaction()
  end

  @impl true
  def list_jobs(opts \\ []) do
    queue = Keyword.get(opts, :queue)
    state = Keyword.get(opts, :state)

    transaction(fn ->
      all_jobs()
      |> Enum.filter(fn job ->
        (is_nil(queue) or job.queue == queue) and (is_nil(state) or job.state == state)
      end)
    end)
    |> normalize_transaction()
  end

  @impl true
  def list_jobs_page(opts \\ []) do
    queue = Keyword.get(opts, :queue)
    states = Keyword.get(opts, :states)
    limit = Keyword.get(opts, :limit, 50)
    offset = Keyword.get(opts, :offset, 0)
    order = Keyword.get(opts, :order, :newest)

    transaction(fn ->
      jobs =
        all_jobs()
        |> Enum.filter(fn job ->
          (is_nil(queue) or job.queue == queue) and
            (is_nil(states) or job.state in states)
        end)
        |> sort_jobs_for_page(order)

      %{jobs: jobs |> Enum.drop(offset) |> Enum.take(limit), total: length(jobs)}
    end)
    |> normalize_transaction()
  end

  defp sort_jobs_for_page(jobs, :newest) do
    Enum.sort_by(jobs, &job_page_sort_time/1, {:desc, DateTime})
  end

  defp sort_jobs_for_page(jobs, :oldest) do
    Enum.sort_by(jobs, &job_page_sort_time/1, DateTime)
  end

  defp job_page_sort_time(job) do
    job.inserted_at || job.available_at || DateTime.utc_now()
  end

  @impl true
  def list_dead_jobs(opts \\ []) do
    list_jobs(Keyword.put(opts, :state, :dead))
  end

  @impl true
  def insert_history_event(_job_id, event) do
    case transaction(fn ->
           write_history_record(event)
           :ok
         end) do
      {:atomic, :ok} -> :ok
      {:aborted, reason} -> {:error, reason}
    end
  end

  @impl true
  def list_history(job_id) do
    transaction(fn ->
      :mnesia.select(@history, [
        {
          {:"$1", :"$2", :"$3", :"$4"},
          [{:==, :"$3", job_id}],
          [:"$4"]
        }
      ])
      |> Enum.map(&decode_term/1)
      |> Enum.sort_by(& &1.inserted_at, DateTime)
    end)
    |> normalize_transaction()
  end

  @impl true
  def promote_scheduled(now) do
    if table_exists?(@jobs) do
      transaction(fn ->
        all_jobs()
        |> Enum.filter(&scheduled_due?(&1, now))
        |> Enum.map(&promote_job!(&1, now))
        |> length()
      end)
      |> promote_scheduled_result()
    else
      0
    end
  end

  defp scheduled_due?(job, now) do
    (job.state == :scheduled and job.scheduled_at) &&
      DateTime.compare(job.scheduled_at, now) != :gt
  end

  defp promote_job!(job, now) do
    updated = %{job | state: :available, available_at: now} |> Job.normalize()
    :ok = transition!(:scheduled, :available)

    commit_job_with_history!(updated, job.id, :scheduled, :scheduled, :available, %{})
  end

  @impl true
  def clear_unique_index(cutoff) do
    transaction(fn ->
      # Collect first, then delete, so the fold never sees its own deletes.
      stale = :mnesia.foldl(&collect_stale_row(&1, &2, cutoff), [], @unique)
      Enum.each(stale, &:mnesia.delete_object/1)
      length(stale)
    end)
    |> elem(1)
  end

  defp collect_stale_row({@unique, _fp, job_id} = row, acc, cutoff) do
    if stale_unique_row?(read_job(job_id), cutoff), do: [row | acc], else: acc
  end

  @impl true
  def prunable_jobs(cutoff) do
    transaction(fn ->
      all_jobs()
      |> Enum.filter(fn job ->
        job.state in [:completed, :cancelled, :discarded] and prunable?(job, cutoff)
      end)
    end)
    |> elem(1)
  end

  # Mnesia has no index on the finish time, so the batch is chosen from a scan,
  # but each tick's deletes run in bounded transactions.
  @impl true
  def prune(cutoff, limit) when is_integer(limit) and limit > 0 do
    {:atomic, pruned} =
      transaction(fn ->
        all_jobs()
        |> Enum.filter(fn job ->
          job.state in [:completed, :cancelled, :discarded] and prunable?(job, cutoff)
        end)
        |> Enum.sort_by(&finished_at_usec/1)
        |> Enum.take(limit)
        |> Enum.map(fn job ->
          _ = clear_unique_for_job_id(job.id)
          _ = :mnesia.delete({@jobs, job.id})
          _ = delete_history_for_job(job.id)
          %{id: job.id, queue: job.queue, state: job.state}
        end)
      end)

    {length(pruned), pruned}
  end

  defp finished_at_usec(job) do
    case job.completed_at || job.discarded_at || job.cancelled_at || job.inserted_at do
      %DateTime{} = at -> DateTime.to_unix(at, :microsecond)
      _ -> 0
    end
  end

  @impl true
  def delete(id) do
    _ =
      transaction(fn ->
        _ = clear_unique_for_job_id(id)
        _ = :mnesia.delete({@jobs, id})
        _ = delete_history_for_job(id)
      end)

    :ok
  end

  @impl true
  def all, do: transaction(fn -> all_jobs() end) |> elem(1)

  @impl true
  def start_job(%Job{} = job, claimant, now \\ DateTime.utc_now()) do
    do_start_job(job.id, claimant, now)
  end

  defp do_start_job(job_id, claimant, now) do
    transaction(fn ->
      current = fetch_job!(job_id)

      case current.state do
        :claimed ->
          start_claimed_job!(current, claimant, now)

        other ->
          abort({:invalid_state, other})
      end
    end)
    |> normalize_transaction()
  end

  defp start_claimed_job!(current, claimant, now) do
    :ok = transition!(:claimed, :running)

    running =
      current
      |> Map.merge(%{state: :running, started_at: now, node: Map.get(claimant, :node, node())})
      |> Job.normalize()

    commit_job_with_history!(running, current.id, :started, :claimed, :running, claimant)
  end

  @impl true
  def write_batch(batch) do
    transaction(fn ->
      :mnesia.write({@batches, batch.batch_id, :erlang.term_to_binary(batch)})
      batch
    end)
    |> normalize_transaction()
  end

  @impl true
  def fetch_batch(batch_id) do
    transaction(fn ->
      case :mnesia.read(@batches, batch_id) do
        [{_, _, binary}] -> decode_term(binary)
        [] -> abort(:not_found)
      end
    end)
    |> normalize_transaction()
  end

  @impl true
  def insert_jobs(jobs, opts \\ []) when is_list(jobs) and is_list(opts) do
    with {:ok, chunk_size} <- fetch_chunk_size(opts) do
      write_job_chunks(jobs, chunk_size, opts)
    end
  end

  defp write_job_chunks(jobs, chunk_size, opts) do
    history = history_mode(opts)
    on_error = Keyword.get(opts, :on_error, :continue)

    jobs
    |> pair_unique_opts(Keyword.get(opts, :unique_opts))
    |> Enum.chunk_every(chunk_size)
    |> Enum.reduce_while({0, [], []}, fn chunk, acc ->
      reduce_job_chunk(chunk, acc, history, on_error, opts)
    end)
    |> summarize_job_chunks()
  end

  # The callback contract keeps `jobs` and `:unique_opts` as two lists. They
  # are paired once here so chunk writes never index into a list.
  defp pair_unique_opts(jobs, uniques) when is_list(uniques) do
    padded = Stream.concat(uniques, Stream.repeatedly(fn -> false end))

    Enum.zip_with(jobs, padded, fn
      job, %{fingerprint: _} = unique -> {job, unique}
      job, _other -> {job, false}
    end)
  end

  defp pair_unique_opts(jobs, _uniques), do: Enum.map(jobs, &{&1, false})

  # Per-chunk ids and errors are kept newest first and flattened once.
  defp reduce_job_chunk(chunk, {offset, ids, errors}, history, on_error, opts) do
    case insert_jobs_chunk(chunk, offset, history, on_error, opts) do
      {:ok, %{ids: chunk_ids, errors: chunk_errors}} ->
        {:cont, {offset + length(chunk), [chunk_ids | ids], [chunk_errors | errors]}}

      {:error, reason} ->
        {:halt, {:error, reason}}
    end
  end

  defp summarize_job_chunks({:error, reason}), do: {:error, reason}

  defp summarize_job_chunks({_offset, ids, errors}) do
    {:ok,
     %{
       ids: ids |> Enum.reverse() |> Enum.concat(),
       errors: errors |> Enum.reverse() |> Enum.concat()
     }}
  end

  @impl true
  def open_batch(parent_job_id, batch_attrs) when is_map(batch_attrs) do
    transaction(fn ->
      parent = fetch_job!(parent_job_id)

      unless parent.state == :running do
        abort({:invalid_state, parent.state})
      end

      batch_id = Map.fetch!(batch_attrs, :batch_id)

      batch =
        Map.merge(
          %{
            parent_job_id: parent_job_id,
            child_job_ids: [],
            pending_count: 0,
            expected_count: 0,
            status: :loading
          },
          batch_attrs
        )

      :mnesia.write({@batches, batch_id, :erlang.term_to_binary(batch)})
      batch
    end)
    |> normalize_transaction()
  end

  @impl true
  def close_batch(batch_id) do
    transaction(fn ->
      batch = fetch_batch!(batch_id)

      unless batch.status == :loading do
        abort(:closed)
      end

      parent = fetch_job!(batch.parent_job_id)

      unless parent.state == :running do
        abort({:invalid_state, parent.state})
      end

      parent =
        parent
        |> Map.merge(%{state: :waiting_for_children, batch_id: batch.batch_id})
        |> Job.normalize()

      :ok = transition!(:running, :waiting_for_children)

      child_count = Map.get(batch, :expected_count, length(batch.child_job_ids))

      _ =
        commit_job_with_history!(
          parent,
          parent.id,
          :batch_started,
          :running,
          :waiting_for_children,
          %{batch_id: batch.batch_id, child_count: child_count}
        )

      batch = %{batch | status: :running}
      :mnesia.write({@batches, batch.batch_id, :erlang.term_to_binary(batch)})

      cond do
        batch.pending_count > 0 ->
          {:pending, batch}

        batch_succeeded?(batch) ->
          {:complete, batch, parent}

        true ->
          {:fail, batch, parent}
      end
    end)
    |> normalize_batch_child_transaction()
  end

  @impl true
  def record_batch_appended(batch_id, ids) when is_list(ids) do
    transaction(fn ->
      append_ids_to_batch!(batch_id, ids)
    end)
    |> normalize_transaction()
  end

  @impl true
  def start_batch(parent_job_id, child_jobs, batch_attrs) when is_list(child_jobs) do
    transaction(fn ->
      parent = fetch_job!(parent_job_id)

      unless parent.state == :running do
        abort({:invalid_state, parent.state})
      end

      batch_id = Map.fetch!(batch_attrs, :batch_id)

      parent =
        parent
        |> Map.merge(%{state: :waiting_for_children, batch_id: batch_id})
        |> Job.normalize()

      :ok = transition!(:running, :waiting_for_children)

      _ =
        commit_job_with_history!(
          parent,
          parent_job_id,
          :child_created,
          :running,
          :waiting_for_children,
          %{batch_id: batch_id, child_count: length(child_jobs)}
        )

      child_ids =
        Enum.map(child_jobs, fn job ->
          insert_batch_child!(Job.normalize(job), parent_job_id, batch_id)
        end)

      batch =
        Map.merge(batch_attrs, %{
          batch_id: batch_id,
          parent_job_id: parent_job_id,
          child_job_ids: child_ids,
          pending_count: length(child_ids)
        })

      :mnesia.write({@batches, batch_id, :erlang.term_to_binary(batch)})

      _ =
        commit_job_with_history!(
          parent,
          parent_job_id,
          :batch_started,
          :running,
          :waiting_for_children,
          %{batch_id: batch_id, child_count: length(child_ids)}
        )

      batch
    end)
    |> normalize_transaction()
  end

  @impl true
  def record_batch_child_finished(%Job{batch_id: batch_id} = child) when not is_nil(batch_id) do
    transaction(fn ->
      batch = fetch_batch!(batch_id)

      if batch.pending_count <= 0 or batch.status not in [:loading, :running] do
        abort(:already_finished)
      end

      parent = fetch_job!(batch.parent_job_id)
      batch = apply_child_to_batch(batch, child)

      :mnesia.write({@batches, batch.batch_id, :erlang.term_to_binary(batch)})

      cond do
        batch.status == :loading or batch.pending_count > 0 ->
          {:pending, batch}

        batch_succeeded?(batch) ->
          {:complete, batch, parent}

        true ->
          {:fail, batch, parent}
      end
    end)
    |> normalize_batch_child_transaction()
  end

  def record_batch_child_finished(_), do: {:ok, :ignored}

  @impl true
  def list_batches do
    transaction(fn ->
      :mnesia.select(@batches, [{{:"$1", :_, :"$2"}, [], [:"$2"]}])
      |> Enum.map(&decode_term/1)
    end)
    |> elem(1)
  end

  @impl true
  def write_schedule(schedule) do
    transaction(fn ->
      :mnesia.write({@schedules, schedule.id, :erlang.term_to_binary(schedule)})
      schedule
    end)
    |> normalize_transaction()
  end

  # The write lock makes a second caller wait until the first commits. Writes
  # the function makes through Kathikon run in nested transactions, so they
  # commit or abort with this one.
  @impl true
  def lock_schedule(id, fun) when is_function(fun, 1) do
    transaction(fn ->
      case :mnesia.read(@schedules, id, :write) do
        [{_, _, binary}] -> apply_schedule_fun(fun, decode_term(binary))
        [] -> abort(:not_found)
      end
    end)
    |> normalize_transaction()
  end

  defp apply_schedule_fun(fun, schedule) do
    case fun.(schedule) do
      {:write, updated, result} ->
        :mnesia.write({@schedules, updated.id, :erlang.term_to_binary(updated)})
        result

      {:ok, result} ->
        result

      {:error, reason} ->
        abort(reason)
    end
  end

  @impl true
  def fetch_schedule(id) do
    transaction(fn ->
      case :mnesia.read(@schedules, id) do
        [{_, _, binary}] -> decode_term(binary)
        [] -> abort(:not_found)
      end
    end)
    |> normalize_transaction()
  end

  @impl true
  def delete_schedule(id) do
    _ = transaction(fn -> _ = :mnesia.delete({@schedules, id}) end)
    :ok
  end

  @impl true
  def list_schedules do
    transaction(fn ->
      :mnesia.select(@schedules, [{{:"$1", :_, :"$2"}, [], [:"$2"]}])
      |> Enum.map(&decode_term/1)
    end)
    |> elem(1)
  end

  defp insert_jobs_chunk(chunk, offset, history, on_error, opts) do
    batch_id = Keyword.get(opts, :batch_id)

    transaction(fn ->
      {ids, errors} =
        chunk
        |> Enum.with_index()
        |> Enum.reduce({[], []}, fn {{job, unique}, index}, acc ->
          place_chunk_job(job, unique, index, offset, history, on_error, acc)
        end)

      ids = Enum.reverse(ids)
      _ = if batch_id && ids != [], do: append_ids_to_batch!(batch_id, ids)
      %{ids: ids, errors: Enum.reverse(errors)}
    end)
    |> normalize_transaction()
  end

  defp place_chunk_job(job, false, index, offset, history, on_error, acc) do
    place_plain_chunk_job(job, index, offset, history, on_error, acc)
  end

  defp place_chunk_job(job, unique, index, offset, history, on_error, {ids, errors}) do
    case find_unique_conflict(unique) do
      {:conflict, existing} ->
        place_unique_conflict(existing, unique, index, offset, on_error, {ids, errors})

      :none ->
        place_plain_chunk_job(job, index, offset, history, on_error, {ids, errors}, unique)
    end
  end

  defp place_unique_conflict(
         existing,
         %{on_conflict: :coalesce},
         _index,
         _offset,
         _on_error,
         {ids, errors}
       ) do
    {[existing.id | ids], errors}
  end

  defp place_unique_conflict(
         _existing,
         %{on_conflict: :error},
         index,
         offset,
         on_error,
         {ids, errors}
       ) do
    if on_error == :abort do
      abort(:unique)
    else
      {ids, [{offset + index, :unique} | errors]}
    end
  end

  defp place_plain_chunk_job(job, index, offset, history, on_error, acc, unique \\ false)

  defp place_plain_chunk_job(job, index, offset, history, on_error, {ids, errors}, unique) do
    case read_job(job.id) do
      nil ->
        _ = persist_new_job!(job, history)
        _ = if unique, do: write_unique_index(job, unique)
        {[job.id | ids], errors}

      _existing when on_error == :abort ->
        abort({:already_exists, job.id})

      _existing ->
        {ids, [{offset + index, {:already_exists, job.id}} | errors]}
    end
  end

  defp append_ids_to_batch!(batch_id, ids) do
    batch = fetch_batch!(batch_id)

    unless batch.status == :loading do
      abort(:closed)
    end

    count = length(ids)

    batch = %{
      batch
      | child_job_ids: batch.child_job_ids ++ ids,
        pending_count: batch.pending_count + count,
        expected_count: Map.get(batch, :expected_count, 0) + count
    }

    :mnesia.write({@batches, batch.batch_id, :erlang.term_to_binary(batch)})
    batch
  end

  defp persist_new_job!(job, :none) do
    _ = write_job(Job.normalize(job))
    job.id
  end

  defp persist_new_job!(job, :record) do
    job = Job.normalize(job)

    _ =
      commit_job_with_history!(job, job.id, :inserted, nil, job.state, %{
        queue: job.queue
      })

    if job.batch_id do
      _ =
        write_history_event(job.id, :child_created, nil, job.state, %{
          parent_job_id: job.parent_job_id,
          batch_id: job.batch_id
        })
    end

    job.id
  end

  defp fetch_chunk_size(opts) do
    case Keyword.get(opts, :chunk_size, Kathikon.Config.insert_many_chunk_size()) do
      size when is_integer(size) and size > 0 -> {:ok, size}
      other -> {:error, {:invalid_chunk_size, other}}
    end
  end

  defp history_mode(opts) do
    case Keyword.get(opts, :history, false) do
      true -> :record
      _ -> :none
    end
  end

  defp insert_batch_child!(job, parent_job_id, batch_id) do
    case read_job(job.id) do
      nil ->
        _ =
          commit_job_with_history!(
            job,
            job.id,
            :inserted,
            nil,
            job.state,
            %{queue: job.queue, parent_job_id: parent_job_id, batch_id: batch_id}
          )

        _ =
          commit_job_with_history!(
            job,
            job.id,
            :child_created,
            nil,
            job.state,
            %{parent_job_id: parent_job_id, batch_id: batch_id}
          )

        job.id

      _ ->
        abort({:already_exists, job.id})
    end
  end

  defp fetch_job!(id) do
    case read_job(id) do
      nil -> abort(:not_found)
      job -> job
    end
  end

  defp fetch_batch!(batch_id) do
    case :mnesia.read(@batches, batch_id) do
      [{_, _, binary}] -> decode_term(binary)
      [] -> abort(:not_found)
    end
  end

  defp apply_child_to_batch(batch, child) do
    case child.state do
      :completed ->
        %{
          batch
          | pending_count: batch.pending_count - 1,
            success_count: batch.success_count + 1
        }

      state when state in [:failed, :dead, :discarded] ->
        %{
          batch
          | pending_count: batch.pending_count - 1,
            failure_count: batch.failure_count + 1
        }

      :cancelled ->
        %{
          batch
          | pending_count: batch.pending_count - 1,
            cancelled_count: batch.cancelled_count + 1
        }

      _ ->
        batch
    end
  end

  defp batch_succeeded?(%{success_policy: :all_succeeded, failure_count: 0, cancelled_count: 0}),
    do: true

  defp batch_succeeded?(%{success_policy: :allow_partial, success_count: s}) when s > 0, do: true

  defp batch_succeeded?(%{success_policy: {:at_least, n}, success_count: s}), do: s >= n
  defp batch_succeeded?(_), do: false

  defp normalize_batch_child_transaction({:atomic, {:pending, batch}}),
    do: {:ok, :pending, batch}

  defp normalize_batch_child_transaction({:atomic, {:complete, batch, parent}}),
    do: {:ok, :complete, batch, parent}

  defp normalize_batch_child_transaction({:atomic, {:fail, batch, parent}}),
    do: {:ok, :fail, batch, parent}

  defp normalize_batch_child_transaction({:aborted, :not_found}), do: {:error, :not_found}

  defp normalize_batch_child_transaction({:aborted, :already_finished}),
    do: {:ok, :already_finished}

  defp normalize_batch_child_transaction({:aborted, reason}), do: {:error, reason}

  defp read_job(id) do
    case :mnesia.read(@jobs, id) do
      [{_, _, binary}] -> Job.from_record({@jobs, id, binary})
      [] -> nil
    end
  end

  defp write_job(%Job{} = job) do
    :mnesia.write(Job.to_record(job))
    job
  end

  defp commit_job_with_history!(job, job_id, event, from_state, to_state, metadata) do
    _ = write_job(job)
    _ = write_history_event(job_id, event, from_state, to_state, metadata)
    job
  end

  defp write_unique_job!(job, unique) do
    case read_job(job.id) do
      nil ->
        job = Job.normalize(job)

        _ =
          commit_job_with_history!(
            job,
            job.id,
            :inserted,
            nil,
            job.state,
            %{queue: job.queue}
          )

        _ = write_unique_index(job, unique)
        job

      _ ->
        abort({:already_exists, job.id})
    end
  end

  defp find_unique_conflict(unique) do
    now = DateTime.utc_now()
    cutoff = DateTime.add(now, -Kathikon.Config.retention_period(), :millisecond)

    :mnesia.read({@unique, unique.fingerprint})
    |> Enum.find_value(:none, &conflict_from_unique_row(&1, unique, now, cutoff))
  end

  # Rows whose job is gone, or gave up (`:failed`/`:dead`) before the retention
  # cutoff, are deleted as they are read, so they stop slowing down inserts.
  defp conflict_from_unique_row({@unique, _fp, job_id} = row, unique, now, cutoff) do
    existing = read_job(job_id)

    cond do
      stale_unique_row?(existing, cutoff) ->
        _ = :mnesia.delete_object(row)
        false

      Unique.conflict?(existing, unique, now) ->
        {:conflict, existing}

      true ->
        false
    end
  end

  # Failed and dead jobs are never pruned, so their index rows are cleared
  # once the job is older than the retention period.
  defp stale_unique_row?(nil, _cutoff), do: true

  defp stale_unique_row?(%Job{state: state} = job, cutoff) when state in [:failed, :dead] do
    DateTime.compare(job.failed_at || job.inserted_at, cutoff) != :gt
  end

  defp stale_unique_row?(%Job{}, _cutoff), do: false

  defp resolve_unique_conflict(existing, %{on_conflict: :coalesce}), do: existing
  defp resolve_unique_conflict(_existing, %{on_conflict: :error}), do: abort(:unique)

  defp write_unique_index(job, unique) do
    :mnesia.write({@unique, unique.fingerprint, job.id})
    job
  end

  # Index rows outlive terminal transitions: `:completed` jobs must keep
  # blocking duplicates for the period. They are removed only when the job is
  # deleted (`delete/1`, which the pruner calls).
  defp clear_unique_for_job_id(job_id) do
    @unique
    |> :mnesia.index_read(job_id, :job_id)
    |> Enum.each(fn row -> _ = :mnesia.delete_object(row) end)

    :ok
  end

  defp write_history_event(job_id, event, from_state, to_state, metadata) do
    History.build_event(job_id, event, from_state, to_state, metadata)
    |> write_history_record()
  end

  defp write_history_record(event) do
    :mnesia.write({@history, event.id, event.job_id, :erlang.term_to_binary(event)})
    :ok
  end

  defp delete_history_for_job(job_id) do
    :mnesia.select(@history, [{{:"$1", :"$2", :"$3", :_}, [{:==, :"$3", job_id}], [:"$2"]}])
    |> Enum.each(fn id -> _ = :mnesia.delete({@history, id}) end)

    :ok
  end

  defp transition!(from, to) do
    case StateMachine.transition(from, to) do
      :ok -> :ok
      {:error, reason} -> abort(reason)
    end
  end

  defp same_claimant?(job, claimant) do
    job.claimant && job.claimant[:dispatcher_id] == claimant[:dispatcher_id]
  end

  defp apply_job_changes(job, changes) do
    changes = normalize_changes(changes)
    new_state = Map.get(changes, :state, job.state)

    if new_state != job.state do
      :ok = transition!(job.state, new_state)
    end

    updated = struct(job, Map.to_list(changes)) |> Job.normalize()
    _ = write_job(updated)
    updated
  end

  defp resolve_claimed_job(job, claimant) do
    if same_claimant?(job, claimant), do: job, else: abort(:already_claimed)
  end

  defp claim_available_job(job_id, job, claimant, now) do
    if Job.claimable?(job, now) do
      write_claimed_job(job_id, job, claimant, now)
    else
      abort(:not_claimable)
    end
  end

  defp write_claimed_job(job_id, job, claimant, now) do
    claimed =
      job
      |> Map.merge(%{
        state: :claimed,
        claimed_at: now,
        claimant: claimant,
        node: Map.get(claimant, :node, node())
      })
      |> Job.normalize()

    :ok = transition!(job.state, :claimed)
    commit_job_with_history!(claimed, job_id, :claimed, job.state, :claimed, claimant)
  end

  defp discard_job_record(%{state: :discarded} = job, _, _, _, _), do: job

  defp discard_job_record(job, job_id, reason, metadata, now) do
    from = job.state
    :ok = validate_discard_transition!(from)

    discarded =
      job
      |> Map.merge(%{
        state: :discarded,
        discarded_at: now,
        last_error: inspect_error(reason),
        completed_at: now
      })
      |> Job.normalize()

    commit_job_with_history!(
      discarded,
      job_id,
      :discarded,
      from,
      :discarded,
      Map.put(metadata, :reason, reason)
    )
  end

  defp validate_discard_transition!(from) do
    case from do
      :failed ->
        :ok = transition!(:failed, :discarded)

      :running ->
        :ok = transition!(:running, :discarded)

      :dead ->
        :ok = transition!(:dead, :discarded)

      other when other in [:retryable, :available, :scheduled, :claimed] ->
        :ok = transition!(other, :discarded)

      _ ->
        abort({:invalid_state, from})
    end
  end

  defp default_claimant do
    %{
      node: node(),
      pid: inspect(self()),
      claimed_at: DateTime.utc_now(),
      dispatcher_id: self()
    }
  end

  defp map_to_job(map) when is_map(map) do
    struct(Job, Map.to_list(map))
  end

  defp normalize_changes(changes) do
    changes
    |> Enum.map(fn
      {k, v} when is_atom(k) -> {k, v}
      {k, v} -> {String.to_existing_atom(k), v}
    end)
    |> Map.new()
  rescue
    ArgumentError -> changes
  end

  defp inspect_error(error), do: inspect(error, pretty: true, limit: 50)

  defp sort_claimable(jobs) do
    Enum.sort_by(jobs, fn job ->
      {-job.priority, DateTime.to_unix(job.available_at || job.inserted_at, :microsecond)}
    end)
  end

  defp prunable?(job, cutoff) do
    timestamp =
      job.completed_at || job.discarded_at || job.cancelled_at || job.inserted_at

    timestamp && DateTime.compare(timestamp, cutoff) != :gt
  end

  defp all_jobs do
    :mnesia.select(@jobs, [{{:"$1", :_, :"$2"}, [], [:"$2"]}])
    |> Enum.map(&Job.decode_payload/1)
  end

  defp decode_term(binary), do: :erlang.binary_to_term(binary, [:safe])

  defp transaction(fun), do: Context.transaction(fun)

  defp abort(reason), do: Context.abort(reason)

  defp normalize_transaction({:atomic, result}), do: {:ok, result}
  defp normalize_transaction({:aborted, :not_found}), do: {:error, :not_found}
  defp normalize_transaction({:aborted, reason}), do: {:error, reason}

  defp promote_scheduled_result({:atomic, count}) when is_integer(count), do: count
  defp promote_scheduled_result({:aborted, _}), do: 0

  defp normalize_claim_transaction({:atomic, job}), do: {:ok, job}
  defp normalize_claim_transaction({:aborted, :not_found}), do: {:error, :not_found}

  defp normalize_claim_transaction({:aborted, reason})
       when reason in [:already_claimed, :not_claimable],
       do: {:error, reason}

  defp normalize_claim_transaction({:aborted, reason}), do: {:error, reason}

  defp delete_existing_tables do
    Enum.each(@tables, &delete_table_if_exists/1)
  end

  defp with_mnesia_for_reset(fun) do
    case :mnesia.system_info(:is_running) do
      :yes ->
        fun.()

      :stopping ->
        _ = :mnesia.stop()
        _ = :mnesia.start()
        fun.()

      :no ->
        _ = :mnesia.start()
        fun.()
    end
  end

  defp delete_table_if_exists(table) do
    if table_exists?(table), do: safe_delete_table(table)
  end

  defp safe_delete_table(table) do
    case :mnesia.delete_table(table) do
      {:atomic, :ok} -> :ok
      {:aborted, {:no_exists, ^table}} -> :ok
      {:aborted, reason} -> raise "failed to delete mnesia table #{table}: #{inspect(reason)}"
    end
  end

  defp ensure_schema do
    case Kathikon.Config.mnesia_copies() do
      :disc -> ensure_disc_schema()
      :ram -> ensure_running()
    end
  end

  defp ensure_disc_schema do
    _ = stop_mnesia()

    case :mnesia.create_schema([node()]) do
      :ok -> :ok
      {:error, {_, {:already_exists, _}}} -> :ok
      {:error, {:already_exists, _}} -> :ok
      other -> raise "failed to create mnesia schema: #{inspect(other)}"
    end

    ensure_running()
  end

  defp stop_mnesia do
    case :mnesia.system_info(:is_running) do
      :yes -> _ = :mnesia.stop()
      :stopping -> _ = :mnesia.stop()
      :no -> :ok
    end
  end

  defp delete_schema_if_present do
    case :mnesia.delete_schema([node()]) do
      :ok -> :ok
      {:error, {_, :not_exists}} -> :ok
      other -> raise "failed to delete mnesia schema: #{inspect(other)}"
    end
  end

  defp ensure_running do
    case :mnesia.system_info(:is_running) do
      :yes ->
        :ok

      :no ->
        _ = :mnesia.start()

      :stopping ->
        _ = :mnesia.stop()
        _ = :mnesia.start()
    end
  end

  defp ensure_tables do
    create_table(@jobs, [:id, :payload])
    create_table(@history, [:id, :job_id, :payload])
    create_table(@batches, [:batch_id, :payload])
    create_table(@schedules, [:id, :payload])
    create_bag_table(@unique, [:fingerprint, :job_id])

    case :mnesia.wait_for_tables(@tables, 5_000) do
      :ok -> ensure_unique_job_id_index()
      {:timeout, tables} -> raise "timed out waiting for mnesia tables: #{inspect(tables)}"
      {:error, reason} -> raise "mnesia table error: #{inspect(reason)}"
    end
  end

  defp create_table(table, attributes) do
    opts = [attributes: attributes, type: :ordered_set] ++ storage_opts()
    ensure_table(table, opts)
  end

  defp create_bag_table(table, attributes) do
    opts = [attributes: attributes, type: :bag, index: [:job_id]] ++ storage_opts()
    ensure_table(table, opts)
  end

  # Tables created before the job_id index existed need it added in place.
  # A table created with the index already present returns `already_exists`.
  defp ensure_unique_job_id_index do
    case :mnesia.add_table_index(@unique, :job_id) do
      {:atomic, :ok} -> :ok
      {:aborted, {:already_exists, _table, _attr}} -> :ok
      {:aborted, reason} -> raise "failed to index mnesia table #{@unique}: #{inspect(reason)}"
    end
  end

  defp ensure_table(table, opts) do
    if table_exists?(table) and copy_mismatch?(table), do: safe_delete_table(table)
    create_if_missing(table, opts)
  end

  defp copy_mismatch?(table) do
    case Kathikon.Config.mnesia_copies() do
      :ram -> node() not in :mnesia.table_info(table, :ram_copies)
      :disc -> node() not in :mnesia.table_info(table, :disc_copies)
    end
  end

  defp storage_opts do
    case Kathikon.Config.mnesia_copies() do
      :ram -> [ram_copies: [node()]]
      :disc -> [disc_copies: [node()]]
    end
  end

  defp create_if_missing(table, opts) do
    if table_exists?(table) do
      :ok
    else
      case :mnesia.create_table(table, opts) do
        {:atomic, :ok} -> :ok
        {:aborted, {:already_exists, ^table, _}} -> :ok
        {:aborted, reason} -> raise "failed to create mnesia table #{table}: #{inspect(reason)}"
      end
    end
  end

  defp table_exists?(table) do
    :mnesia.system_info(:is_running) == :yes and table in :mnesia.system_info(:tables)
  catch
    :exit, _ -> false
  end
end
