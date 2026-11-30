if Code.ensure_loaded?(Ecto.Adapters.SQL) do
  defmodule Kathikon.Storage.Ecto do
    @moduledoc """
    SQL implementation of `Kathikon.Storage`, built on Ecto, for PostgreSQL, MySQL 8
    and SQLite. New in v0.6.0.

    Use it when your app and its one-off `mix` or `eval` tasks must share one job
    store, or when several nodes run dispatchers against the same queues. The jobs live
    in the database, so any process that reaches it can enqueue a job and any node
    that runs a dispatcher for the queue can run it.

    The module implements every callback of `Kathikon.Storage`, optional ones included.
    Functions that implement callbacks take their documentation from the callback. It
    is compiled only when `ecto_sql` is available.

    ## Databases

    The backend picks its SQL from the adapter of your repo. Your app depends on
    `ecto_sql` and the driver of its database, which Kathikon lists as optional
    dependencies.

    | Database | Adapter | Driver | Tested on | Nodes |
    |----------|---------|--------|-----------|-------|
    | PostgreSQL | `Ecto.Adapters.Postgres` | `postgrex` | 14 and 16 | many |
    | MySQL | `Ecto.Adapters.MyXQL` | `myxql` | 8.0 and 8.4 | many |
    | SQLite | `Ecto.Adapters.SQLite3` | `ecto_sqlite3` | 3.35 and newer | one |

    `setup/0` raises `ArgumentError` for any other adapter. It raises a `RuntimeError`
    for a MySQL server older than 8.0.1 (it has no `SKIP LOCKED`), a MariaDB server, or
    a SQLite older than 3.35 (it has no `RETURNING`). SQLite allows one writer at a time and its file belongs to
    one machine, so it suits a single node, a script and an embedded app, not a
    cluster. Each backend keeps the behaviour of the others, and the same storage
    contract suite runs against all three. How each does it differs:

      * PostgreSQL locks the job rows with `FOR UPDATE SKIP LOCKED`, and serializes unique
        inserts with a transaction-scoped advisory lock.
      * MySQL locks the same way, but claims one state at a time, pins the index of the
        claim and promotion queries, and runs every transaction at `READ COMMITTED`. It serializes unique inserts with the
        `kathikon_locks` table: 256 rows, one `SELECT ... FOR UPDATE` per fingerprint.
        It retries a transaction that InnoDB aborts for a deadlock, three times.
      * SQLite takes no row locks. Every transaction starts with `BEGIN IMMEDIATE`, so
        writers queue up and each one sees the committed state of all earlier writers.

    ## Configuration

        config :kathikon,
          storage_backend: Kathikon.Storage.Ecto,
          repo: MyApp.Repo,
          autostart: false

      * `:storage_backend` - set to `Kathikon.Storage.Ecto`. The default is
        `Kathikon.Storage.Mnesia`.
      * `:repo` - your `Ecto.Repo`. Required: without it `Kathikon.Config.repo!/0`
        raises `ArgumentError`. The repo must be running before Kathikon starts.
      * `:autostart` - `false` stops the `:kathikon` application from starting the
        Kathikon supervision tree at boot (it would start before your repo). Add
        `Kathikon` to your own supervision tree after the repo instead. Default `true`.
      * `:dispatch` - `false` makes a node enqueue without running jobs. See
        `Kathikon.Config.dispatch?/0`.
      * `:insert_many_chunk_size` - default chunk size for `insert_jobs/2` (500).

    `setup/0` does not create tables. It checks that the repo is running, that its
    adapter is supported, that `kathikon_jobs` exists and that the schema version in
    `kathikon_meta` is at least `Kathikon.Storage.Ecto.Migration.current_version/0`. It
    raises `ArgumentError` when the repo is not running, and raises with the migration
    to run when the tables are missing or older than the code needs.
    Create the tables with `Kathikon.Storage.Ecto.Migration`. See
    `docs/guides/ecto-backend.md` for the full setup.

    ## Tables and columns

    | Table | Columns | Holds |
    |-------|---------|-------|
    | `kathikon_jobs` | `id`, `queue`, `worker`, `state`, `priority`, `available_at`, `scheduled_at`, `inserted_at`, `finished_at`, `batch_id`, `parent_job_id`, `unique_fingerprint`, `payload` | one row per job |
    | `kathikon_history` | `id`, `seq`, `job_id`, `inserted_at`, `payload` | one row per history event |
    | `kathikon_batches` | `batch_id`, `parent_job_id`, `status`, `payload` | one row per batch |
    | `kathikon_schedules` | `id`, `last_fired_at`, `payload` | one row per recurring schedule |
    | `kathikon_meta` | `name`, `value` | the schema version, in the row `version` |
    | `kathikon_locks` | `id` | MySQL only: 256 rows that serialize unique inserts |

    Atoms (`queue`, `state`, `status`) and modules (`worker`) are stored as text. The
    `payload` column (`bytea`, `blob` on SQLite, `longblob` on MySQL) holds the whole
    job, event, batch or schedule as an
    Erlang term (`:erlang.term_to_binary/1`), read back with `:erlang.binary_to_term/2`
    and the `:safe` option. The other columns are copies for querying and are rewritten
    on every write. The payload is the source of truth: do not change a job with SQL,
    because the next write from Kathikon restores the payload values. You cannot query
    job args in SQL.

    `finished_at` holds `completed_at`, else `discarded_at`, else `cancelled_at`, else
    `failed_at`, else `inserted_at`. The pruner compares it with a cutoff, and so does
    `clear_unique_index/1` for failed and dead jobs. `kathikon_history.seq` orders
    events that share an `inserted_at`; SQLite has no `seq` column and uses its `rowid`.
    Timestamps are `utc_datetime_usec`.

    ## Transactions and claims

    Every callback that writes runs in one transaction. On PostgreSQL and MySQL a
    transition locks its job row with `SELECT ... FOR UPDATE`, so two transitions of the
    same job queue up. On SQLite the transaction itself is the lock. A rolled-back
    transaction becomes `{:error, reason}`.

    `claim_available_jobs/3` and `claim_and_start_available_jobs/3` select due rows,
    ordered by priority descending, then `available_at`, then `inserted_at`. On
    PostgreSQL and MySQL the select uses `FOR UPDATE SKIP LOCKED`: a row that another
    transaction holds locked is skipped, not waited for, so dispatchers on different
    nodes never claim the same job and never block each other. MySQL runs one select
    for `:available` and one for `:retryable`, and merges them, because one select over
    both states would lock every claimable row of the queue. On SQLite a claim runs in
    an immediate transaction, so a second claimer waits for the first to commit.
    `claim_job/2`, which targets one id, waits for the row. `promote_scheduled/1` claims
    the same way and promotes at most 1,000 jobs per call.

    ## Uniqueness

    The fingerprint of a unique insert is stored in `kathikon_jobs.unique_fingerprint`.
    `insert_unique/2` first locks the fingerprint until the transaction ends, then looks
    for a job with the same fingerprint, a state in the `:states` list and an anchor
    timestamp inside the period, then writes. The lock is a transaction-scoped advisory
    lock (`pg_advisory_xact_lock`) on PostgreSQL, and a `SELECT ... FOR UPDATE` of one
    of the 256 rows of `kathikon_locks` on MySQL. SQLite needs none, because its
    transactions never overlap. Inserts with the same fingerprint wait for each other,
    so concurrent duplicates produce one job. Other inserts do not wait, except on
    SQLite, where all writers queue. There is no unique index: the lock provides the
    guarantee. `insert_jobs/2` takes the locks of a chunk in sorted order, so overlapping
    chunks from different callers cannot deadlock.

    Deleting a job frees its fingerprint. The pruner never deletes `:failed` and `:dead`
    jobs, so `clear_unique_index/1` sets `unique_fingerprint` to `NULL` on those that
    gave up at or before `now - retention_period`, and keeps the job. A unique insert does the
    same for its own fingerprint, under the lock, before it looks for a conflict. So an
    old failed or dead job stops blocking a matching insert, even with
    `period: :infinity`, as on the Mnesia backend.

    ## Bulk insert

    `insert_jobs/2` runs one transaction per chunk of `:chunk_size` jobs. A chunk with no
    uniqueness is written with multi-row inserts of at most 2,000 rows that skip
    existing ids (`ON CONFLICT DO NOTHING`; MySQL checks the ids first and falls back to
    single inserts), and a job whose id already exists is reported as an error. A
    chunk that has any unique job is written job by job, so that each fingerprint is
    checked under its lock. History events are written in statements of at most 2,000
    rows.

    ## Jobs this node cannot read

    A payload is decoded with `:erlang.binary_to_term/2` and the `:safe` option, which
    refuses to create atoms. A job whose payload names an atom this node does not have
    cannot be decoded here. That happens when nodes run different releases: during a
    rolling deploy that adds a worker, the old nodes lack the new module's atom, and
    after one that removes a worker, the new nodes lack the old one. It also happens
    when a script enqueues args with atoms the worker nodes never mention.

    Such a job is often one another node can run, so it is not discarded:

      * A claim leaves it out and it stays `:available`, for a node that can decode it.
        This node remembers its id for 10 minutes (at most 1,000 ids), so later claims
        leave it out without reading it, and jobs behind it in the queue are claimed.
        The first time, a warning is logged and `[:kathikon, :job, :undecodable]` is
        emitted with `action: :skipped`.
      * With `config :kathikon, undecodable: :cancel`, the claim cancels it instead
        (history reason `:undecodable`, `action: :cancelled`). Use it only when every
        node that polls a queue always runs the same code.
      * Listings (`list_jobs/1`, `list_jobs_page/1`, `all/0`) and `prunable_jobs/1`
        return a stub built from the columns: `id`, `queue`, `state`, `priority` and the
        timestamps, `worker` as the module name string, `args: %{}` and
        `error: :undecodable`. `fetch/1` returns `{:error, :undecodable}`.
      * `cancel_job/3` and `discard_job/3` work on it by its columns, and the promoter
        promotes it by its columns. A unique insert still counts it as a conflict.
      * The `state` column is authoritative: after such a change the payload keeps the
        old state, and a node that can decode the job reads the state from the column.

    Keep args to strings, numbers, lists and maps with string keys, and remove a
    worker module only after its queued jobs have run.

    ## Limitations

      * PostgreSQL, MySQL 8 and SQLite only. MariaDB and other databases are refused.
      * SQLite is for one node. Do not put its file on a network share or share it
        between machines. Its writers queue behind one lock, so keep the repo pool small.
      * On MySQL, Kathikon sets `READ COMMITTED` for each of its own transactions, so you
        need not change the isolation level of your repo. Do not read or write the
        Kathikon tables inside a long transaction of your own, because the row locks it
        holds make claims skip or wait.
      * A job claimed by a node that dies stays `:claimed` or `:running`. There are no
        leases yet.
      * `list_jobs/1`, `list_dead_jobs/1`, `all/0` and `prunable_jobs/1` decode every
        matching row. Use `list_jobs_page/1` for large tables.
      * `reset!/0` empties the tables and keeps them, because they belong to your
        migrations. It does not drop them.
      * Pausing a queue stops the dispatcher of the node that pauses it, not of the
        cluster.

    ## Examples

    These examples call the backend directly. Application code uses `Kathikon.insert/3`.

        iex> alias Kathikon.Job
        iex> alias Kathikon.Storage.Ecto, as: EctoStorage
        iex> :ok = EctoStorage.setup()
        iex> job = Job.build(MyApp.EmailWorker, %{"to" => "a@b.com"}, queue: :default)
        iex> {:ok, stored} = EctoStorage.insert(job)
        iex> stored.state
        :available
        iex> claimant = %{node: node(), pid: "doc", claimed_at: DateTime.utc_now(), dispatcher_id: self()}
        iex> {:ok, [running]} = EctoStorage.claim_and_start_available_jobs(:default, 1, claimant)
        iex> {running.id == job.id, running.state}
        {true, :running}

    The queryable columns follow the job:

        iex> job = Kathikon.Job.build(MyApp.EmailWorker, %{}, queue: :priority, priority: 3)
        iex> {:ok, _stored} = Kathikon.Storage.Ecto.insert(job)
        iex> sql = "SELECT queue, state, priority FROM kathikon_jobs WHERE id = '\#{job.id}'"
        iex> %{rows: [row]} = Ecto.Adapters.SQL.query!(Kathikon.Config.repo!(), sql, [])
        iex> row
        ["priority", "available", 3]

    A unique insert stores the fingerprint on the row, and a duplicate coalesces:

        iex> unique = %{fingerprint: "welcome-1", period: 60, timestamp: :inserted_at, states: [:available], on_conflict: :coalesce}
        iex> first = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
        iex> second = Kathikon.Job.build(MyApp.EmailWorker, %{}, [])
        iex> {:ok, a} = Kathikon.Storage.Ecto.insert_unique(first, unique)
        iex> {:ok, b} = Kathikon.Storage.Ecto.insert_unique(second, unique)
        iex> a.id == b.id
        true
        iex> sql = "SELECT unique_fingerprint FROM kathikon_jobs"
        iex> Ecto.Adapters.SQL.query!(Kathikon.Config.repo!(), sql, []).rows
        [["welcome-1"]]

    Bulk insert reports ids in input order:

        iex> jobs = for n <- 1..3, do: Kathikon.Job.build(MyApp.ImportWorker, %{"n" => n}, [])
        iex> {:ok, %{ids: ids, errors: []}} = Kathikon.Storage.Ecto.insert_jobs(jobs, chunk_size: 2)
        iex> ids == Enum.map(jobs, & &1.id)
        true
    """

    @behaviour Kathikon.Storage

    import Ecto.Query

    alias Kathikon.{Config, History, Job, Job.StateMachine, Unique}
    alias Kathikon.Storage.Ecto.{BatchRecord, Dialect, HistoryRecord, JobRecord, ScheduleRecord}
    alias Kathikon.Storage.Ecto.Migration
    alias Kathikon.Storage.Undecodable

    require Logger

    @dialyzer {:no_return, abort: 1}

    @claimable_states ["available", "retryable"]
    @prunable_states ["completed", "cancelled", "discarded"]
    @gave_up_states ["failed", "dead"]
    @rows_per_statement 2_000
    @promote_limit 1_000

    # -- setup -----------------------------------------------------------------

    @impl true
    def setup do
      repo = Config.repo!()
      ensure_started!(repo)
      dialect = Dialect.for_repo(repo)
      ensure_tables!(repo, dialect)
      ensure_schema_version!(repo)

      case dialect.check_version(repo) do
        :ok -> :ok
        {:error, message} -> raise message
      end
    end

    @impl true
    def clear_jobs!, do: clear_jobs!(3)

    # A running dispatcher or pruner can lock the same rows in another order, and
    # the database then aborts one side with a deadlock. The reset is retried.
    defp clear_jobs!(attempts) do
      {:ok, :ok} =
        tx(fn ->
          Enum.each([HistoryRecord, JobRecord, BatchRecord, ScheduleRecord], fn schema ->
            repo().delete_all(schema)
          end)
        end)

      :ok
    rescue
      error ->
        if attempts > 1 and dialect().deadlock?(error) do
          clear_jobs!(attempts - 1)
        else
          reraise error, __STACKTRACE__
        end
    end

    # Tables belong to the host's migrations, so reset only empties them.
    @impl true
    def reset!, do: clear_jobs!()

    defp ensure_started!(repo) do
      if is_nil(Process.whereis(repo)) do
        raise ArgumentError,
              "#{inspect(repo)} is not started. Start it before Kathikon, " <>
                "and set `config :kathikon, autostart: false` so the app does not " <>
                "start Kathikon before your repo."
      end
    end

    defp ensure_tables!(repo, dialect) do
      case repo.query("SELECT 1 FROM kathikon_jobs LIMIT 0", []) do
        {:ok, _} ->
          :ok

        {:error, error} ->
          if dialect.missing_table?(error) do
            raise "Kathikon tables are missing. Add a migration that calls " <>
                    "Kathikon.Storage.Ecto.Migration.up/0 and run it."
          else
            raise error
          end
      end
    end

    # A schema older than the code fails here, at boot, instead of in a query
    # later. A newer schema is accepted, so a node of the previous release keeps
    # running while a rolling deploy migrates ahead of it.
    defp ensure_schema_version!(repo) do
      current = Migration.current_version()

      case Migration.migrated_version(repo) do
        version when version >= current ->
          :ok

        0 ->
          raise "The Kathikon schema version is not recorded: the kathikon_meta table " <>
                  "is missing or empty. Add a migration that calls " <>
                  "Kathikon.Storage.Ecto.Migration.up/0 and run it."

        version ->
          raise "The Kathikon tables are at schema version #{version}, and this release " <>
                  "needs version #{current}. Add a migration that calls " <>
                  "Kathikon.Storage.Ecto.Migration.up(version: #{current}) and run it."
      end
    end

    # -- insert / update / fetch -----------------------------------------------

    @impl true
    def insert(%Job{} = job) do
      case insert_job(job) do
        {:ok, id} -> fetch(id)
        other -> other
      end
    end

    @impl true
    def insert_job(%Job{} = job) do
      tx(fn ->
        job = Job.normalize(job)

        case insert_row(job, nil) do
          :exists ->
            {:refused, {:already_exists, job.id}}

          :inserted ->
            write_history_event(job.id, :inserted, nil, job.state, %{queue: job.queue})
            job.id
        end
      end)
      |> refused()
    end

    def insert_job(job) when is_map(job) do
      job
      |> map_to_job()
      |> insert_job()
    end

    # An insert that writes nothing (the id exists, or a unique conflict with
    # `on_conflict: :error`) returns its error without rolling back. Inside the
    # host app's own transaction, a rollback would doom that whole transaction;
    # this way the app can handle the error and go on.
    defp refused({:ok, {:refused, reason}}), do: {:error, reason}
    defp refused(result), do: result

    @impl true
    def update(%Job{} = job) do
      tx(fn ->
        case read_job(job.id, lock: true) do
          nil -> abort({:not_found, job.id})
          _ -> write_job(Job.normalize(job))
        end
      end)
    end

    @impl true
    def update_job(id, changes) when is_map(changes) do
      tx(fn ->
        case read_job(id, lock: true) do
          nil -> abort(:not_found)
          job -> apply_job_changes(job, changes)
        end
      end)
    end

    @impl true
    def fetch(id), do: get_job(id)

    @impl true
    def get_job(id) do
      case read_row(id, []) do
        nil -> {:error, :not_found}
        row -> fetched(decode_or_stub(row))
      end
    end

    defp fetched(%Job{} = job), do: {:ok, job}
    defp fetched({:undecodable, _stub, _error}), do: {:error, :undecodable}

    # -- uniqueness ------------------------------------------------------------

    @impl true
    def insert_unique(%Job{} = job, unique) when is_map(unique) do
      tx(fn ->
        lock_fingerprints([unique])

        case find_unique_conflict(unique) do
          {:conflict, existing} ->
            resolve_unique_conflict(existing, unique)

          :none ->
            insert_unique_row!(job, unique)
        end
      end)
      |> refused()
    end

    defp insert_unique_row!(job, unique) do
      job = Job.normalize(job)

      case insert_row(job, unique.fingerprint) do
        :exists ->
          {:refused, {:already_exists, job.id}}

        :inserted ->
          write_history_event(job.id, :inserted, nil, job.state, %{queue: job.queue})
          job
      end
    end

    # One lock per fingerprint for the rest of the transaction, taken in sorted order
    # so two chunks that share fingerprints cannot deadlock. How the lock is taken
    # depends on the database: see `Kathikon.Storage.Ecto.Dialect`.
    defp lock_fingerprints(uniques) do
      fingerprints =
        for %{fingerprint: fingerprint} <- uniques do
          fingerprint
        end
        |> Enum.uniq()
        |> Enum.sort()

      dialect().lock_fingerprints(repo(), fingerprints)
    end

    @impl true
    def clear_unique_index(%DateTime{} = cutoff) do
      {count, _} =
        cutoff
        |> usec()
        |> stale_fingerprint_rows()
        |> repo().update_all(set: [unique_fingerprint: nil])

      count
    end

    # Rows whose job gave up (`:failed` or `:dead`) at or before `cutoff` and still
    # hold a fingerprint. The jobs are never pruned, so without this they would block
    # a matching insert for as long as they exist.
    defp stale_fingerprint_rows(cutoff) do
      from(j in JobRecord,
        where:
          j.state in ^@gave_up_states and not is_nil(j.unique_fingerprint) and
            j.finished_at <= ^cutoff
      )
    end

    # Lazy counterpart of `clear_unique_index/1` for one fingerprint, called under
    # that fingerprint's advisory lock: a failed or dead job older than the retention
    # period stops blocking this insert at once, without waiting for a pruner tick.
    defp clear_stale_fingerprint(fingerprint, now) do
      cutoff = usec(DateTime.add(now, -Config.retention_period(), :millisecond))

      cutoff
      |> stale_fingerprint_rows()
      |> where([j], j.unique_fingerprint == ^fingerprint)
      |> repo().update_all(set: [unique_fingerprint: nil])
    end

    defp find_unique_conflict(unique) do
      now = DateTime.utc_now()
      states = Enum.map(unique.states, &Atom.to_string/1)
      clear_stale_fingerprint(unique.fingerprint, now)

      from(j in JobRecord,
        where: j.unique_fingerprint == ^unique.fingerprint and j.state in ^states,
        order_by: [asc: j.inserted_at],
        select:
          {j.id, j.payload, j.queue, j.worker, j.state, j.priority, j.inserted_at, j.scheduled_at,
           j.available_at}
      )
      |> within_unique_window(unique, now)
      |> repo().all()
      |> Enum.map(&job_or_stub/1)
      |> Enum.find_value(:none, fn existing ->
        if Unique.conflict?(existing, unique, now), do: {:conflict, existing}, else: false
      end)
    end

    # The SQL filter only narrows the candidates. `Unique.conflict?/3` stays the
    # single source of truth for what counts as a conflict.
    defp within_unique_window(query, %{period: :infinity}, _now), do: query

    defp within_unique_window(query, %{period: period, timestamp: :inserted_at}, now) do
      cutoff = usec(DateTime.add(now, -period, :second))
      where(query, [j], j.inserted_at >= ^cutoff)
    end

    defp within_unique_window(query, %{period: period, timestamp: :scheduled_at}, now) do
      cutoff = usec(DateTime.add(now, -period, :second))
      where(query, [j], coalesce(j.scheduled_at, j.inserted_at) >= ^cutoff)
    end

    defp resolve_unique_conflict(existing, %{on_conflict: :coalesce}), do: existing
    defp resolve_unique_conflict(_existing, %{on_conflict: :error}), do: {:refused, :unique}

    # -- claim / start ---------------------------------------------------------

    @impl true
    def claim(queue, now) do
      claimant = default_claimant()

      case claim_available_jobs(queue, 1, claimant) do
        {:ok, [job | _]} -> start_job(job, claimant, now)
        {:ok, []} -> :not_found
        {:error, reason} -> {:error, reason}
      end
    end

    @impl true
    def claim_job(job_id, claimant) do
      now = DateTime.utc_now()

      tx(fn ->
        case read_job(job_id, lock: true) do
          nil -> abort(:not_found)
          %{state: :claimed} = job -> resolve_claimed_job(job, claimant)
          job -> claim_available_job(job_id, job, claimant, now)
        end
      end)
    end

    @impl true
    def claim_available_jobs(queue, limit, claimant) when limit > 0 do
      now = DateTime.utc_now()

      tx(fn ->
        queue
        |> claimable_jobs(limit, now)
        |> Enum.map(fn job -> write_claimed_job(job.id, job, claimant, now) end)
      end)
    end

    @impl true
    def claim_and_start_available_jobs(queue, limit, claimant) when limit > 0 do
      now = DateTime.utc_now()

      tx(fn ->
        queue
        |> claimable_jobs(limit, now)
        |> Enum.map(fn job ->
          claimed = write_claimed_job(job.id, job, claimant, now)
          start_claimed_job!(claimed, claimant, now)
        end)
      end)
    end

    defp claimable_jobs(queue, limit, now) do
      queue_name = to_string(queue)
      skip_ids = Undecodable.skip_ids(queue_name)
      now = usec(now)
      groups = dialect().claim_state_groups(@claimable_states)

      jobs =
        Enum.flat_map(groups, fn states ->
          from(j in JobRecord,
            where: j.queue == ^queue_name and j.state in ^states and j.available_at <= ^now,
            order_by: [desc: j.priority, asc: j.available_at, asc: j.inserted_at],
            limit: ^limit,
            select:
              {j.id, j.payload, j.queue, j.worker, j.state, j.priority, j.inserted_at,
               j.scheduled_at, j.available_at}
          )
          |> skip_undecodable(skip_ids)
          |> with_index_hint(:claim)
          |> with_lock(dialect().claim_lock())
          |> repo().all()
          |> Enum.flat_map(&claimable_row(&1, now))
        end)

      # One group is already in claim order. With several (MySQL), merge them and
      # keep the best. Each group's select locked up to `limit` rows, so up to
      # `groups × limit` rows are locked and the surplus is dropped here. Those
      # rows stay locked until this claim commits, and other claimers skip them
      # in that window. The window is one short transaction, so this is accepted
      # rather than re-selecting the surplus without the lock.
      case groups do
        [_single] -> jobs
        _several -> jobs |> Enum.sort_by(&claim_order/1) |> Enum.take(limit)
      end
    end

    defp skip_undecodable(query, []), do: query
    defp skip_undecodable(query, ids), do: where(query, [j], j.id not in ^ids)

    # A row this node cannot decode is left out of the claim. By default it stays
    # available for a node that can decode it; with `undecodable: :cancel` it is
    # cancelled here. See "Jobs this node cannot read" in the moduledoc.
    defp claimable_row(row, now) do
      case decode_or_stub(row) do
        %Job{} = job ->
          [job]

        {:undecodable, stub, error} ->
          handle_undecodable(stub, error, now)
          []
      end
    end

    defp handle_undecodable(stub, error, now) do
      queue = to_string(stub.queue)

      case Config.undecodable() do
        :cancel ->
          _ = cancel_undecodable!(stub, now)
          report_undecodable(stub, error, :cancelled)

        :skip ->
          if Undecodable.remember(stub.id, queue), do: report_undecodable(stub, error, :skipped)
      end
    end

    defp report_undecodable(stub, error, action) do
      Logger.warning(
        "[kathikon] job #{stub.id} (worker #{stub.worker}, queue #{stub.queue}) cannot be " <>
          "decoded on this node and was #{action}: #{Exception.message(error)}"
      )

      Kathikon.Telemetry.event([:job, :undecodable], %{count: 1}, %{
        job_id: stub.id,
        queue: stub.queue,
        worker: stub.worker,
        state: stub.state,
        action: action,
        node: node()
      })
    end

    defp with_index_hint(query, name) do
      case dialect().index_hint(name) do
        nil -> query
        hint -> from(j in query, hints: [unsafe_fragment(^hint)])
      end
    end

    defp claim_order(job) do
      {-(job.priority || 0), usec_value(job.available_at), usec_value(job.inserted_at)}
    end

    defp usec_value(nil), do: 0
    defp usec_value(%DateTime{} = datetime), do: DateTime.to_unix(datetime, :microsecond)

    @impl true
    def start_job(%Job{} = job, claimant, now \\ DateTime.utc_now()) do
      tx(fn ->
        current = fetch_job!(job.id)

        case current.state do
          :claimed -> start_claimed_job!(current, claimant, now)
          other -> abort({:invalid_state, other})
        end
      end)
    end

    # -- transitions -----------------------------------------------------------

    @impl true
    def defer_job(job_id, scheduled_at, metadata) do
      tx(fn ->
        job = fetch_job!(job_id)
        from = job.state

        if from != :running, do: abort({:invalid_state, from})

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
        commit_job_with_history!(deferred, job_id, :deferred, from, :scheduled, metadata)
      end)
    end

    @impl true
    def complete_job(job_id, result, metadata) do
      now = DateTime.utc_now()

      tx(fn ->
        job = fetch_job!(job_id)
        from = job.state

        if from not in [:running, :waiting_for_children], do: abort({:invalid_state, from})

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
    end

    @impl true
    def fail_job(job_id, error, metadata) do
      now = DateTime.utc_now()
      reason = inspect_error(error)

      tx(fn ->
        job = fetch_job!(job_id)
        from = job.state
        attempt = Map.get(metadata, :attempt, job.attempts + 1)
        entry = %{at: DateTime.to_iso8601(now), attempt: attempt, reason: reason}
        errors = job.errors ++ [entry]

        cond do
          from not in [:running, :waiting_for_children] ->
            abort({:invalid_state, from})

          attempt >= job.max_attempts ->
            fail_to_dead!(job, from, attempt, reason, errors, now, metadata)

          true ->
            retry_later!(job, from, attempt, reason, errors, now, metadata)
        end
      end)
    end

    defp fail_to_dead!(job, from, attempt, reason, errors, now, metadata) do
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
          job.id,
          :failed,
          from,
          :failed,
          Map.put(metadata, :reason, reason)
        )

      dead = failed |> Map.merge(%{state: :dead}) |> Job.normalize()
      :ok = transition!(:failed, :dead)
      commit_job_with_history!(dead, job.id, :moved_to_dead, :failed, :dead, metadata)
    end

    defp retry_later!(job, from, attempt, reason, errors, now, metadata) do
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
        job.id,
        :failed,
        from,
        :retryable,
        Map.put(metadata, :backoff, backoff)
      )
    end

    @impl true
    def retry_job(job_id, opts \\ []) do
      now = DateTime.utc_now()
      schedule_in = Keyword.get(opts, :in, 0)
      available_at = DateTime.add(now, schedule_in, :second)

      tx(fn ->
        job = fetch_job!(job_id)

        unless job.state in [:retryable, :failed, :dead], do: abort({:invalid_state, job.state})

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

        commit_job_with_history!(retried, job_id, :retry_scheduled, job.state, target, %{
          in: schedule_in
        })
      end)
    end

    @impl true
    def discard_job(job_id, reason, metadata) do
      now = DateTime.utc_now()

      tx(fn ->
        case fetch_job_or_stub!(job_id) do
          {:undecodable, stub, _error} ->
            :ok = validate_discard_transition!(stub.state)

            transition_columns!(
              stub,
              :discarded,
              :discarded,
              Map.put(metadata, :reason, reason),
              now
            )

          job ->
            discard_job_record(job, job_id, reason, metadata, now)
        end
      end)
    end

    @impl true
    def cancel_job(job_id, reason, metadata) do
      now = DateTime.utc_now()

      tx(fn ->
        job_or_stub = fetch_job_or_stub!(job_id)
        job = undecoded_job(job_or_stub)

        if job.state in [:completed, :cancelled, :discarded, :dead],
          do: abort({:invalid_state, job.state})

        if job.state == :running, do: abort(:running)

        if match?({:undecodable, _, _}, job_or_stub) do
          transition_columns!(
            job,
            :cancelled,
            :cancelled,
            Map.put(metadata, :reason, reason),
            now
          )
        else
          cancel_job_record(job, job_id, reason, metadata, now)
        end
      end)
    end

    defp cancel_job_record(job, job_id, reason, metadata, now) do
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
    end

    @impl true
    def move_to_dead_letter(job_id, reason, metadata) do
      tx(fn ->
        job = fetch_job!(job_id)

        unless job.state in [:failed, :running, :retryable],
          do: abort({:invalid_state, job.state})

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
    end

    # -- queries ---------------------------------------------------------------

    @impl true
    def list_jobs(opts \\ []) do
      jobs =
        from(j in JobRecord,
          order_by: [asc: j.inserted_at, asc: j.id],
          select:
            {j.id, j.payload, j.queue, j.worker, j.state, j.priority, j.inserted_at,
             j.scheduled_at, j.available_at}
        )
        |> filter_queue(Keyword.get(opts, :queue))
        |> filter_states(single_state(Keyword.get(opts, :state)))
        |> repo().all()
        |> Enum.map(&job_or_stub/1)

      {:ok, jobs}
    end

    @impl true
    def list_jobs_page(opts \\ []) do
      limit = Keyword.get(opts, :limit, 50)
      offset = Keyword.get(opts, :offset, 0)
      order = Keyword.get(opts, :order, :newest)

      base =
        from(j in JobRecord)
        |> filter_queue(Keyword.get(opts, :queue))
        |> filter_states(Keyword.get(opts, :states))

      total = repo().aggregate(base, :count)

      jobs =
        base
        |> page_order(order)
        |> limit(^limit)
        |> offset(^offset)
        |> select(
          [j],
          {j.id, j.payload, j.queue, j.worker, j.state, j.priority, j.inserted_at, j.scheduled_at,
           j.available_at}
        )
        |> repo().all()
        |> Enum.map(&job_or_stub/1)

      {:ok, %{jobs: jobs, total: total}}
    end

    defp page_order(query, :newest), do: order_by(query, [j], desc: j.inserted_at, desc: j.id)
    defp page_order(query, :oldest), do: order_by(query, [j], asc: j.inserted_at, asc: j.id)

    defp filter_queue(query, nil), do: query

    defp filter_queue(query, queue) do
      name = to_string(queue)
      where(query, [j], j.queue == ^name)
    end

    defp filter_states(query, nil), do: query

    defp filter_states(query, states) do
      names = Enum.map(states, &Atom.to_string/1)
      where(query, [j], j.state in ^names)
    end

    defp single_state(nil), do: nil
    defp single_state(state), do: [state]

    @impl true
    def list_dead_jobs(opts \\ []) do
      list_jobs(Keyword.put(opts, :state, :dead))
    end

    @impl true
    def all do
      from(j in JobRecord,
        order_by: [asc: j.inserted_at, asc: j.id],
        select:
          {j.id, j.payload, j.queue, j.worker, j.state, j.priority, j.inserted_at, j.scheduled_at,
           j.available_at}
      )
      |> repo().all()
      |> Enum.map(&job_or_stub/1)
    end

    # -- history ---------------------------------------------------------------

    @impl true
    def insert_history_event(_job_id, event) do
      write_history_record(event)
    end

    @impl true
    def list_history(job_id) do
      order_column = dialect().history_order_column()

      events =
        from(h in HistoryRecord,
          where: h.job_id == ^job_id,
          order_by: [asc: h.inserted_at, asc: fragment("?", literal(^order_column))],
          select: h.payload
        )
        |> repo().all()
        |> Enum.map(&decode_term/1)

      {:ok, events}
    end

    # -- scheduling and pruning ------------------------------------------------

    @impl true
    def promote_scheduled(now) do
      result =
        tx(fn ->
          now
          |> due_scheduled_jobs()
          |> Enum.map(&promote_job!(&1, now))
          |> length()
        end)

      case result do
        {:ok, count} -> count
        {:error, _} -> 0
      end
    end

    defp due_scheduled_jobs(now) do
      now = usec(now)

      from(j in JobRecord,
        where: j.state == "scheduled" and j.scheduled_at <= ^now,
        order_by: [asc: j.scheduled_at],
        limit: ^@promote_limit,
        select:
          {j.id, j.payload, j.queue, j.worker, j.state, j.priority, j.inserted_at, j.scheduled_at,
           j.available_at}
      )
      |> with_index_hint(:scheduled)
      |> with_lock(dialect().claim_lock())
      |> repo().all()
      |> Enum.map(&decode_or_stub/1)
    end

    # A job this node cannot decode is promoted by its columns, so it does not
    # block promotion of the others.
    defp promote_job!({:undecodable, stub, _error}, now) do
      transition_columns!(stub, :available, :scheduled, %{}, now)
    end

    defp promote_job!(job, now) do
      updated = %{job | state: :available, available_at: now} |> Job.normalize()
      :ok = transition!(:scheduled, :available)
      commit_job_with_history!(updated, job.id, :scheduled, :scheduled, :available, %{})
    end

    @impl true
    def prunable_jobs(cutoff) do
      cutoff = usec(cutoff)

      from(j in JobRecord,
        where: j.state in ^@prunable_states and j.finished_at <= ^cutoff,
        select:
          {j.id, j.payload, j.queue, j.worker, j.state, j.priority, j.inserted_at, j.scheduled_at,
           j.available_at}
      )
      |> repo().all()
      |> Enum.map(&job_or_stub/1)
    end

    # Two statements in one transaction on every database: select the batch
    # (skipping rows another node's pruner holds, where the database has row
    # locks), then delete its history and its rows. The state and queue come from
    # the columns, so no payload is decoded.
    @impl true
    def prune(cutoff, limit) when is_integer(limit) and limit > 0 do
      cutoff = usec(cutoff)

      {:ok, rows} =
        tx(fn ->
          rows =
            from(j in JobRecord,
              where: j.state in ^@prunable_states and j.finished_at <= ^cutoff,
              order_by: [asc: j.finished_at],
              limit: ^limit,
              select: {j.id, j.queue, j.state}
            )
            |> with_lock(dialect().claim_lock())
            |> repo().all()

          delete_rows(Enum.map(rows, &elem(&1, 0)))
          rows
        end)

      pruned =
        Enum.map(rows, fn {id, queue, state} ->
          %{id: id, queue: existing_atom(queue), state: String.to_existing_atom(state)}
        end)

      {length(pruned), pruned}
    end

    defp delete_rows([]), do: :ok

    defp delete_rows(ids) do
      repo().delete_all(from(h in HistoryRecord, where: h.job_id in ^ids))
      repo().delete_all(from(j in JobRecord, where: j.id in ^ids))
      :ok
    end

    @impl true
    def delete(id) do
      _ =
        tx(fn ->
          repo().delete_all(from(h in HistoryRecord, where: h.job_id == ^id))
          repo().delete_all(from(j in JobRecord, where: j.id == ^id))
        end)

      :ok
    end

    # -- bulk insert -----------------------------------------------------------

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
      |> Enum.chunk_every(chunk_size)
      |> Enum.reduce_while({0, [], []}, fn chunk, acc ->
        reduce_job_chunk(chunk, acc, history, on_error, opts)
      end)
      |> summarize_job_chunks()
    end

    # Collects each chunk's lists newest first and joins them once at the end,
    # so a large insert does not copy the ids gathered so far on every chunk.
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
      {:ok, %{ids: join_chunks(ids), errors: join_chunks(errors)}}
    end

    defp join_chunks(chunks), do: chunks |> Enum.reverse() |> Enum.concat()

    defp insert_jobs_chunk(chunk, offset, history, on_error, opts) do
      batch_id = Keyword.get(opts, :batch_id)
      uniques = chunk_uniques(chunk, offset, Keyword.get(opts, :unique_opts))

      tx(fn ->
        lock_fingerprints(Enum.filter(uniques, &is_map/1))

        {ids, errors} =
          if Enum.all?(uniques, &(&1 == false)) do
            insert_plain_chunk(chunk, offset, history, on_error)
          else
            insert_mixed_chunk(chunk, uniques, offset, history, on_error)
          end

        _ = if batch_id && ids != [], do: append_ids_to_batch!(batch_id, ids)
        %{ids: ids, errors: errors}
      end)
    end

    # `unique_opts` lines up with the whole input list; take this chunk's slice.
    defp chunk_uniques(chunk, _offset, nil), do: Enum.map(chunk, fn _ -> false end)

    defp chunk_uniques(chunk, offset, unique_opts) when is_list(unique_opts) do
      slice = Enum.slice(unique_opts, offset, length(chunk))
      padding = List.duplicate(false, length(chunk) - length(slice))

      Enum.map(slice ++ padding, fn
        %{fingerprint: _} = unique -> unique
        _ -> false
      end)
    end

    defp insert_plain_chunk(chunk, offset, history, on_error) do
      jobs = Enum.map(chunk, &Job.normalize/1)
      inserted = insert_job_rows(jobs)

      {ids, errors, written, _pending} =
        jobs
        |> Enum.with_index()
        |> Enum.reduce({[], [], [], inserted}, fn {job, index}, acc ->
          classify_plain_job(job, index, offset, on_error, acc)
        end)

      _ = write_insert_history(Enum.reverse(written), history)
      {Enum.reverse(ids), Enum.reverse(errors)}
    end

    defp classify_plain_job(job, index, offset, on_error, {ids, errors, written, pending}) do
      cond do
        MapSet.member?(pending, job.id) ->
          {[job.id | ids], errors, [job | written], MapSet.delete(pending, job.id)}

        on_error == :abort ->
          abort({:already_exists, job.id})

        true ->
          error = {offset + index, {:already_exists, job.id}}
          {ids, [error | errors], written, pending}
      end
    end

    defp insert_job_rows(jobs) do
      jobs
      |> Enum.map(&job_row(&1, nil))
      |> Enum.chunk_every(@rows_per_statement)
      |> Enum.flat_map(&dialect().insert_new_ids(repo(), JobRecord, &1))
      |> MapSet.new()
    end

    defp insert_mixed_chunk(chunk, uniques, offset, history, on_error) do
      {ids, errors} =
        chunk
        |> Enum.zip(uniques)
        |> Enum.with_index()
        |> Enum.reduce({[], []}, fn {{job, unique}, index}, acc ->
          place_chunk_job(job, unique, index, offset, history, on_error, acc)
        end)

      {Enum.reverse(ids), Enum.reverse(errors)}
    end

    defp place_chunk_job(job, false, index, offset, history, on_error, acc) do
      place_plain_job(job, nil, index, offset, history, on_error, acc)
    end

    defp place_chunk_job(job, unique, index, offset, history, on_error, acc) do
      case find_unique_conflict(unique) do
        {:conflict, existing} ->
          place_unique_conflict(existing, unique, index, offset, on_error, acc)

        :none ->
          place_plain_job(job, unique.fingerprint, index, offset, history, on_error, acc)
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

    defp place_plain_job(job, fingerprint, index, offset, history, on_error, {ids, errors}) do
      job = Job.normalize(job)

      case insert_row(job, fingerprint) do
        :inserted ->
          _ = write_insert_history([job], history)
          {[job.id | ids], errors}

        :exists when on_error == :abort ->
          abort({:already_exists, job.id})

        :exists ->
          {ids, [{offset + index, {:already_exists, job.id}} | errors]}
      end
    end

    defp write_insert_history(_jobs, :none), do: :ok

    defp write_insert_history(jobs, :record) do
      jobs
      |> Enum.flat_map(&insert_history_events/1)
      |> write_history_records()
    end

    defp insert_history_events(job) do
      inserted =
        History.build_event(job.id, :inserted, nil, job.state, %{queue: job.queue})

      if job.batch_id do
        child =
          History.build_event(job.id, :child_created, nil, job.state, %{
            parent_job_id: job.parent_job_id,
            batch_id: job.batch_id
          })

        [inserted, child]
      else
        [inserted]
      end
    end

    defp fetch_chunk_size(opts) do
      case Keyword.get(opts, :chunk_size, Config.insert_many_chunk_size()) do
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

    # -- batches ---------------------------------------------------------------

    @impl true
    def write_batch(batch) do
      tx(fn -> put_batch(batch) end)
    end

    @impl true
    def fetch_batch(batch_id) do
      case read_batch(batch_id) do
        nil -> {:error, :not_found}
        batch -> {:ok, batch}
      end
    end

    @impl true
    def list_batches do
      from(b in BatchRecord, select: b.payload)
      |> repo().all()
      |> Enum.map(&decode_term/1)
    end

    @impl true
    def open_batch(parent_job_id, batch_attrs) when is_map(batch_attrs) do
      tx(fn ->
        parent = fetch_job!(parent_job_id)

        unless parent.state == :running, do: abort({:invalid_state, parent.state})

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

        put_batch(batch)
      end)
    end

    @impl true
    def close_batch(batch_id) do
      tx(fn ->
        batch = fetch_batch!(batch_id)

        unless batch.status == :loading, do: abort(:closed)

        parent = fetch_job!(batch.parent_job_id)

        unless parent.state == :running, do: abort({:invalid_state, parent.state})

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

        batch = put_batch(%{batch | status: :running})
        batch_intent(batch, parent)
      end)
      |> normalize_batch_intent()
    end

    @impl true
    def record_batch_appended(batch_id, ids) when is_list(ids) do
      tx(fn -> append_ids_to_batch!(batch_id, ids) end)
    end

    @impl true
    def start_batch(parent_job_id, child_jobs, batch_attrs) when is_list(child_jobs) do
      tx(fn ->
        parent = fetch_job!(parent_job_id)

        unless parent.state == :running, do: abort({:invalid_state, parent.state})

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
          put_batch(
            Map.merge(batch_attrs, %{
              batch_id: batch_id,
              parent_job_id: parent_job_id,
              child_job_ids: child_ids,
              pending_count: length(child_ids)
            })
          )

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
    end

    @impl true
    def record_batch_child_finished(%Job{batch_id: batch_id} = child) when not is_nil(batch_id) do
      tx(fn ->
        batch = fetch_batch!(batch_id)

        if batch.pending_count <= 0 or batch.status not in [:loading, :running],
          do: abort(:already_finished)

        parent = fetch_job!(batch.parent_job_id)
        batch = batch |> apply_child_to_batch(child) |> put_batch()
        batch_intent(batch, parent)
      end)
      |> normalize_batch_intent()
    end

    def record_batch_child_finished(_), do: {:ok, :ignored}

    defp batch_intent(batch, parent) do
      cond do
        batch.status == :loading or batch.pending_count > 0 -> {:pending, batch}
        batch_succeeded?(batch) -> {:complete, batch, parent}
        true -> {:fail, batch, parent}
      end
    end

    defp normalize_batch_intent({:ok, {:pending, batch}}), do: {:ok, :pending, batch}

    defp normalize_batch_intent({:ok, {:complete, batch, parent}}),
      do: {:ok, :complete, batch, parent}

    defp normalize_batch_intent({:ok, {:fail, batch, parent}}), do: {:ok, :fail, batch, parent}
    defp normalize_batch_intent({:error, :already_finished}), do: {:ok, :already_finished}
    defp normalize_batch_intent({:error, reason}), do: {:error, reason}

    defp append_ids_to_batch!(batch_id, ids) do
      batch = fetch_batch!(batch_id)

      unless batch.status == :loading, do: abort(:closed)

      count = length(ids)

      put_batch(%{
        batch
        | child_job_ids: batch.child_job_ids ++ ids,
          pending_count: batch.pending_count + count,
          expected_count: Map.get(batch, :expected_count, 0) + count
      })
    end

    defp insert_batch_child!(job, parent_job_id, batch_id) do
      if insert_row(job, nil) == :exists, do: abort({:already_exists, job.id})

      _ =
        write_history_event(job.id, :inserted, nil, job.state, %{
          queue: job.queue,
          parent_job_id: parent_job_id,
          batch_id: batch_id
        })

      _ =
        write_history_event(job.id, :child_created, nil, job.state, %{
          parent_job_id: parent_job_id,
          batch_id: batch_id
        })

      job.id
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

    defp batch_succeeded?(%{
           success_policy: :all_succeeded,
           failure_count: 0,
           cancelled_count: 0
         }),
         do: true

    defp batch_succeeded?(%{success_policy: :allow_partial, success_count: s}) when s > 0,
      do: true

    defp batch_succeeded?(%{success_policy: {:at_least, n}, success_count: s}), do: s >= n
    defp batch_succeeded?(_), do: false

    defp put_batch(batch) do
      row = %{
        batch_id: batch.batch_id,
        parent_job_id: Map.get(batch, :parent_job_id),
        status: batch |> Map.get(:status, :running) |> to_string(),
        payload: :erlang.term_to_binary(batch)
      }

      repo().insert_all(
        BatchRecord,
        [row],
        dialect().upsert_opts([:parent_job_id, :status, :payload], :batch_id)
      )

      batch
    end

    defp read_batch(batch_id, opts \\ []) do
      query = from(b in BatchRecord, where: b.batch_id == ^batch_id, select: b.payload)

      query =
        if Keyword.get(opts, :lock, false),
          do: with_lock(query, dialect().row_lock()),
          else: query

      case repo().one(query) do
        nil -> nil
        payload -> decode_term(payload)
      end
    end

    defp fetch_batch!(batch_id) do
      read_batch(batch_id, lock: true) || abort(:not_found)
    end

    # -- schedules -------------------------------------------------------------

    @impl true
    def write_schedule(schedule) do
      row = %{
        id: schedule.id,
        last_fired_at: usec(Map.get(schedule, :last_fired_at)),
        payload: :erlang.term_to_binary(schedule)
      }

      repo().insert_all(
        ScheduleRecord,
        [row],
        dialect().upsert_opts([:last_fired_at, :payload], :id)
      )

      {:ok, schedule}
    end

    # The row lock makes a second caller wait until the first commits, so it
    # reads the schedule the first one wrote. SQLite has no row locks; its
    # transactions start with `BEGIN IMMEDIATE`, which serializes writers.
    @impl true
    def lock_schedule(id, fun) when is_function(fun, 1) do
      tx(fn ->
        query =
          from(s in ScheduleRecord, where: s.id == ^id, select: s.payload)
          |> with_lock(dialect().row_lock())

        case repo().one(query) do
          nil -> abort(:not_found)
          payload -> apply_schedule_fun(fun, decode_term(payload))
        end
      end)
    end

    defp apply_schedule_fun(fun, schedule) do
      case fun.(schedule) do
        {:write, updated, result} ->
          {:ok, _} = write_schedule(updated)
          result

        {:ok, result} ->
          result

        {:error, reason} ->
          abort(reason)
      end
    end

    @impl true
    def fetch_schedule(id) do
      case repo().one(from(s in ScheduleRecord, where: s.id == ^id, select: s.payload)) do
        nil -> {:error, :not_found}
        payload -> {:ok, decode_term(payload)}
      end
    end

    @impl true
    def delete_schedule(id) do
      repo().delete_all(from(s in ScheduleRecord, where: s.id == ^id))
      :ok
    end

    @impl true
    def list_schedules do
      from(s in ScheduleRecord, select: s.payload)
      |> repo().all()
      |> Enum.map(&decode_term/1)
    end

    # -- rows ------------------------------------------------------------------

    defp read_job(id, opts) do
      case read_row(id, opts) do
        nil -> nil
        row -> decode_row(row)
      end
    end

    defp read_row(id, opts) do
      query =
        from(j in JobRecord,
          where: j.id == ^id,
          select:
            {j.id, j.payload, j.queue, j.worker, j.state, j.priority, j.inserted_at,
             j.scheduled_at, j.available_at}
        )

      query =
        if Keyword.get(opts, :lock, false),
          do: with_lock(query, dialect().row_lock()),
          else: query

      repo().one(query)
    end

    defp fetch_job!(id), do: read_job(id, lock: true) || abort(:not_found)

    defp fetch_job_or_stub!(id) do
      case read_row(id, lock: true) do
        nil -> abort(:not_found)
        row -> decode_or_stub(row)
      end
    end

    defp undecoded_job({:undecodable, stub, _error}), do: stub
    defp undecoded_job(%Job{} = job), do: job

    # Decodes a selected row. Raises `ArgumentError` when the payload holds an
    # atom this node does not have; the transitions that need the full job use
    # this, and only a node that could decode a job ever claimed it.
    defp decode_row(row) do
      case decode_or_stub(row) do
        %Job{} = job -> job
        {:undecodable, _stub, error} -> raise error
      end
    end

    # Decodes a selected row, or returns `{:undecodable, stub, error}` when the
    # payload holds an atom this node does not have (`binary_to_term/2` with
    # `:safe` refuses to create atoms). The `state` column wins over the payload,
    # because a job this node could not decode can have changed state by its
    # columns alone.
    defp decode_or_stub(
           {id, payload, _queue, _worker, state, _priority, _ins, _sch, _avail} = row
         ) do
      job = Job.decode_payload(payload)
      %{job | id: id, state: String.to_existing_atom(state)}
    rescue
      error in ArgumentError -> {:undecodable, stub(row), error}
    end

    defp job_or_stub(row), do: undecoded_job(decode_or_stub(row))

    # A job built from the columns alone. `worker` is the module name as a
    # string, because the module, and so its atom, may not exist on this node;
    # `args` is empty and `error` is `:undecodable`.
    defp stub(
           {id, _payload, queue, worker, state, priority, inserted_at, scheduled_at, available_at}
         ) do
      %Job{
        id: id,
        queue: existing_atom(queue),
        worker: worker,
        args: %{},
        state: String.to_existing_atom(state),
        priority: priority,
        inserted_at: inserted_at,
        scheduled_at: scheduled_at,
        available_at: available_at,
        error: :undecodable
      }
    end

    defp existing_atom(name) do
      String.to_existing_atom(name)
    rescue
      ArgumentError -> name
    end

    # A claimable job is `:available` or `:retryable`. A retryable job reaches
    # `:cancelled` only through `:claimed`, so both steps are checked.
    defp cancel_undecodable!(%Job{state: :retryable} = stub, now) do
      :ok = transition!(:retryable, :claimed)

      write_columns!(
        %{stub | state: :claimed},
        :cancelled,
        :cancelled,
        %{reason: :undecodable},
        now
      )
    end

    defp cancel_undecodable!(stub, now) do
      transition_columns!(stub, :cancelled, :cancelled, %{reason: :undecodable}, now)
    end

    # Moves a job this node cannot decode by its columns only, with a history
    # event; the payload is left as it is (see `decode_or_stub/1`).
    defp transition_columns!(stub, to, event, metadata, now) do
      :ok = transition!(stub.state, to)
      write_columns!(stub, to, event, metadata, now)
    end

    defp write_columns!(stub, to, event, metadata, now) do
      now = usec(now)

      changes =
        case to do
          :available -> [state: "available", available_at: now]
          other -> [state: Atom.to_string(other), finished_at: now]
        end

      {1, _} = repo().update_all(from(j in JobRecord, where: j.id == ^stub.id), set: changes)
      _ = write_history_event(stub.id, event, stub.state, to, metadata)
      %{stub | state: to}
    end

    defp decode_term(binary), do: :erlang.binary_to_term(binary, [:safe])

    # Inserts one job row. The conflict clause keeps a duplicate id from raising
    # and aborting the whole Postgres transaction.
    defp insert_row(%Job{} = job, fingerprint) do
      dialect().insert_row(repo(), JobRecord, job_row(job, fingerprint))
    end

    defp write_job(%Job{} = job) do
      job = Job.normalize(job)
      query = from(j in JobRecord, where: j.id == ^job.id)

      case repo().update_all(query, set: job_columns(job)) do
        {1, _} -> job
        {0, _} -> abort(:not_found)
      end
    end

    defp commit_job_with_history!(job, job_id, event, from_state, to_state, metadata) do
      job = write_job(job)
      _ = write_history_event(job_id, event, from_state, to_state, metadata)
      job
    end

    defp job_row(%Job{} = job, fingerprint) do
      job
      |> job_columns()
      |> Map.new()
      |> Map.merge(%{
        id: job.id,
        inserted_at: usec(job.inserted_at || DateTime.utc_now()),
        unique_fingerprint: fingerprint
      })
    end

    defp job_columns(%Job{} = job) do
      [
        queue: to_string(job.queue),
        worker: to_string(job.worker),
        state: Atom.to_string(job.state),
        priority: job.priority || 0,
        available_at: usec(job.available_at),
        scheduled_at: usec(job.scheduled_at),
        finished_at: finished_at(job),
        batch_id: job.batch_id,
        parent_job_id: job.parent_job_id,
        payload: :erlang.term_to_binary(job)
      ]
    end

    # When the job reached the end of its run. A `:failed` or `:dead` job has no
    # completion time, so it uses `failed_at`: the unique-index clearing measures how
    # long ago the job gave up, as the Mnesia backend does.
    defp finished_at(%Job{} = job) do
      usec(
        job.completed_at || job.discarded_at || job.cancelled_at || job.failed_at ||
          job.inserted_at
      )
    end

    # Ecto's `:utc_datetime_usec` only dumps timestamps carrying microsecond precision.
    defp usec(nil), do: nil

    defp usec(%DateTime{microsecond: {value, _precision}} = datetime) do
      datetime =
        if datetime.time_zone == "Etc/UTC",
          do: datetime,
          else: DateTime.shift_zone!(datetime, "Etc/UTC")

      %{datetime | microsecond: {value, 6}}
    end

    defp write_history_event(job_id, event, from_state, to_state, metadata) do
      job_id
      |> History.build_event(event, from_state, to_state, metadata)
      |> write_history_record()
    end

    defp write_history_record(event), do: write_history_records([event])

    defp write_history_records(events) do
      events
      |> Enum.map(fn event ->
        %{
          id: event.id,
          job_id: event.job_id,
          inserted_at: usec(Map.get(event, :inserted_at) || DateTime.utc_now()),
          payload: :erlang.term_to_binary(event)
        }
      end)
      |> Enum.chunk_every(@rows_per_statement)
      |> Enum.each(fn rows ->
        repo().insert_all(HistoryRecord, rows, on_conflict: :nothing)
      end)
    end

    # -- shared transition helpers ---------------------------------------------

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
      write_job(updated)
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

    defp start_claimed_job!(current, claimant, now) do
      :ok = transition!(:claimed, :running)

      running =
        current
        |> Map.merge(%{state: :running, started_at: now, node: Map.get(claimant, :node, node())})
        |> Job.normalize()

      commit_job_with_history!(running, current.id, :started, :claimed, :running, claimant)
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

    defp validate_discard_transition!(from)
         when from in [:failed, :dead, :running, :retryable, :available, :scheduled, :claimed] do
      :ok = transition!(from, :discarded)
    end

    defp validate_discard_transition!(from), do: abort({:invalid_state, from})

    defp default_claimant do
      %{
        node: node(),
        pid: inspect(self()),
        claimed_at: DateTime.utc_now(),
        dispatcher_id: self()
      }
    end

    defp map_to_job(map) when is_map(map), do: struct(Job, Map.to_list(map))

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

    # -- repo ------------------------------------------------------------------

    defp repo, do: Config.repo!()

    defp dialect, do: Dialect.for_repo(repo())

    # A database without the lock (`nil`) skips it: SQLite serializes writers instead.
    # Ecto only accepts a literal lock string, so each lock has its own clause.
    defp with_lock(query, nil), do: query
    defp with_lock(query, :update), do: lock(query, "FOR UPDATE")
    defp with_lock(query, :skip_locked), do: lock(query, "FOR UPDATE SKIP LOCKED")

    defp tx(fun), do: dialect().transaction(repo(), fun)

    defp abort(reason), do: repo().rollback(reason)
  end
end
