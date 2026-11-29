if Code.ensure_loaded?(Ecto.Migration) do
  defmodule Kathikon.Storage.Ecto.Migration do
    @moduledoc """
    Creates and drops the tables used by `Kathikon.Storage.Ecto`.

    Kathikon is a library, so it does not write into your `priv/repo/migrations`.
    Generate a migration in your app with `mix ecto.gen.migration add_kathikon`, and
    call this module from it:

    ```elixir
    defmodule MyApp.Repo.Migrations.AddKathikon do
      use Ecto.Migration

      def up, do: Kathikon.Storage.Ecto.Migration.up()
      def down, do: Kathikon.Storage.Ecto.Migration.down()
    end
    ```

    Then run `mix ecto.migrate`. In a release, run migrations the way you run your
    app's others, before the new code starts. The module is compiled only when
    `ecto_sql` is available.

    `up/0` and `down/0` use the Ecto migration DSL, so they run only inside a migration
    (`Ecto.Migrator` supplies the runner). They have no doctests for that reason. A test
    in Kathikon's suite compiles the example above from this documentation and runs it
    with `Ecto.Migrator`.

    The migration reads the adapter of your repo and creates the tables for it. It
    raises `ArgumentError` for an adapter Kathikon does not support (PostgreSQL, MySQL 8
    and SQLite are supported). The column types below are those of PostgreSQL. The
    differences follow in [Differences by database](#module-differences-by-database).

    ## Tables

      * `kathikon_jobs` - one row per job. Columns: `id` (text, primary key), `queue`,
        `worker` and `state` (text, not null), `priority` (integer, not null, default
        0), `available_at`, `scheduled_at` and `finished_at` (`utc_datetime_usec`),
        `inserted_at` (`utc_datetime_usec`, not null), `batch_id`, `parent_job_id` and
        `unique_fingerprint` (text), and `payload` (`bytea`, not null) with the full
        `%Kathikon.Job{}`, so job terms survive unchanged.
      * `kathikon_history` - durable lifecycle events. Columns: `id` (text, primary key),
        `seq` (`bigserial`, orders events that share an `inserted_at`), `job_id` (text,
        not null), `inserted_at` (`utc_datetime_usec`, not null) and `payload` (`bytea`,
        not null).
      * `kathikon_batches` - batch coordination records. Columns: `batch_id` (text,
        primary key), `parent_job_id` (text), `status` (text, not null) and `payload`
        (`bytea`, not null).
      * `kathikon_schedules` - cron schedules for the built-in scheduler. Columns: `id`
        (text, primary key) and `payload` (`bytea`, not null).
      * `kathikon_locks` - MySQL only. 256 rows with one integer column `id`, seeded
        with 0 to 255. A unique insert locks the row its fingerprint maps to.

    The uniqueness fingerprint lives in `kathikon_jobs.unique_fingerprint`, so no
    separate index table exists. Deleting a job frees its fingerprint, and the pruner
    sets the column to `NULL` on old failed and dead jobs, which it keeps.
    `finished_at` holds the completion, discard or cancel time, else the failure time,
    else `inserted_at`.

    ## Indexes

    On `kathikon_jobs`:

      * `kathikon_jobs_claim_index` on `(queue, priority DESC, available_at)`, partial on
        `state IN ('available', 'retryable')`. Serves claims.
      * `kathikon_jobs_scheduled_index` on `(scheduled_at)`, partial on
        `state = 'scheduled'`. Serves promotion.
      * `kathikon_jobs_prune_index` on `(state, finished_at)`. Serves pruning.
      * `kathikon_jobs_list_index` on `(queue, state, inserted_at)`. Serves listing.
      * `kathikon_jobs_unique_index` on `(unique_fingerprint, inserted_at)`, partial on
        `unique_fingerprint IS NOT NULL`. This is not a unique index: uniqueness is
        enforced with locks.
      * `kathikon_jobs_batch_index` on `(batch_id)`, partial on `batch_id IS NOT NULL`.

    On the other tables: `kathikon_history_job_index` on `(job_id, inserted_at, seq)` and
    `kathikon_batches_parent_index` on `(parent_job_id)`.

    ## Differences by database

    SQLite stores `payload` as a `blob`, and has no `seq` column: history events that
    share an `inserted_at` are ordered by `rowid`, and `kathikon_history_job_index` is on
    `(job_id, inserted_at)`. Its indexes are the PostgreSQL ones. There is no
    `kathikon_locks`.

    MySQL differs more:

      * Key columns (`id`, `queue`, `state`, `batch_id`, `parent_job_id`,
        `unique_fingerprint`, `job_id`, `status`) are `varchar` with the `utf8mb4_bin`
        collation, because MySQL cannot index `TEXT` and its default collation ignores
        case. `payload` is `longblob`, because `blob` stops at 64 KB.
      * There are no partial indexes. `kathikon_jobs_claim_index` is on
        `(queue, state, priority DESC, available_at, inserted_at)`, and
        `kathikon_jobs_scheduled_index` is on `(state, scheduled_at)`. The unique and
        batch indexes cover every row.
      * `kathikon_history` has `seq` (`bigint`, auto-increment) as its primary key and a
        unique index `kathikon_history_id_index` on `id`, because an auto-increment
        column must be a key.
    """

    use Ecto.Migration

    alias Kathikon.Storage.Ecto.Dialect

    # The migration DSL (`create`, `add`, `drop_if_exists`) returns structs that
    # are meant to be ignored.
    @dialyzer {:nowarn_function,
               up: 0,
               down: 0,
               create_jobs: 1,
               create_history: 1,
               create_batches: 1,
               create_schedules: 1,
               create_locks: 1,
               add_key: 4}

    @doc """
    Creates the Kathikon tables and their indexes: four, and a fifth on MySQL.

    Call it from the `up/0` of a migration in your app. It runs the Ecto migration DSL,
    so it works only while `Ecto.Migrator` runs a migration. See the module
    documentation for the tables, columns and indexes.

    Returns `:ok`. Raises the database error when a table already exists, because the
    tables are created with `create table`, not `create_if_not_exists`.

    ```elixir
    def up, do: Kathikon.Storage.Ecto.Migration.up()
    ```
    """
    @spec up() :: :ok
    def up do
      database = database()
      create_jobs(database)
      create_history(database)
      create_batches(database)
      create_schedules(database)
      create_locks(database)
      :ok
    end

    @doc """
    Drops the Kathikon tables with their indexes and all their rows.

    Call it from the `down/0` of the migration that calls `up/0`. Like `up/0`, it works
    only inside a migration. The tables are dropped with `drop_if_exists`, so it also
    succeeds when some tables are already gone.

    Returns `:ok`. The jobs, history, batches and schedules are lost.

    ```elixir
    def down, do: Kathikon.Storage.Ecto.Migration.down()
    ```
    """
    @spec down() :: :ok
    def down do
      drop_if_exists(table(:kathikon_locks))
      drop_if_exists(table(:kathikon_schedules))
      drop_if_exists(table(:kathikon_batches))
      drop_if_exists(table(:kathikon_history))
      drop_if_exists(table(:kathikon_jobs))
      :ok
    end

    defp database, do: Dialect.for_repo(repo()).name()

    # Key columns. MySQL cannot index TEXT without a prefix length, and its default
    # collation ignores case, so a key is a `varchar` with a binary collation there.
    defp key_type(:mysql, size), do: {:string, [size: size, collation: "utf8mb4_bin"]}
    defp key_type(_database, _size), do: {:text, []}

    defp add_key(database, name, size, opts) do
      {type, extra} = key_type(database, size)
      add(name, type, Keyword.merge(extra, opts))
    end

    # MySQL's `blob` stops at 64 KB, and a payload holds the whole job.
    defp payload_type(:mysql), do: :longblob
    defp payload_type(_database), do: :binary

    # MySQL has no partial indexes, so there the `where` clause is dropped and the
    # index covers every row.
    defp index_opts(:mysql, name, _where), do: [name: name]
    defp index_opts(_database, name, where), do: [name: name, where: where]

    defp create_jobs(database) do
      create table(:kathikon_jobs, primary_key: false) do
        add_key(database, :id, 255, primary_key: true)
        add_key(database, :queue, 255, null: false)
        add(:worker, :text, null: false)
        add_key(database, :state, 32, null: false)
        add(:priority, :integer, null: false, default: 0)
        add(:available_at, :utc_datetime_usec)
        add(:scheduled_at, :utc_datetime_usec)
        add(:inserted_at, :utc_datetime_usec, null: false)
        add(:finished_at, :utc_datetime_usec)
        add_key(database, :batch_id, 255, [])
        add_key(database, :parent_job_id, 255, [])
        add_key(database, :unique_fingerprint, 255, [])
        add(:payload, payload_type(database), null: false)
      end

      create(claim_index(database))

      create(
        index(
          :kathikon_jobs,
          scheduled_columns(database),
          index_opts(database, :kathikon_jobs_scheduled_index, "state = 'scheduled'")
        )
      )

      create(index(:kathikon_jobs, [:state, :finished_at], name: :kathikon_jobs_prune_index))

      create(
        index(:kathikon_jobs, [:queue, :state, :inserted_at], name: :kathikon_jobs_list_index)
      )

      create(
        index(
          :kathikon_jobs,
          [:unique_fingerprint, :inserted_at],
          index_opts(database, :kathikon_jobs_unique_index, "unique_fingerprint IS NOT NULL")
        )
      )

      create(
        index(
          :kathikon_jobs,
          [:batch_id],
          index_opts(database, :kathikon_jobs_batch_index, "batch_id IS NOT NULL")
        )
      )
    end

    # MySQL cannot index only the claimable rows, so `state` joins the key: the claim
    # then reads just the `available` and `retryable` entries of the queue, one state at
    # a time, in claim order. `inserted_at` ends the key because it ends the claim's
    # `ORDER BY`, and an ordered index scan is what lets `SKIP LOCKED` lock only the rows
    # that the claim returns.
    defp claim_index(:mysql) do
      index(:kathikon_jobs, [:queue, :state, "priority DESC", :available_at, :inserted_at],
        name: :kathikon_jobs_claim_index
      )
    end

    defp claim_index(database) do
      index(
        :kathikon_jobs,
        [:queue, "priority DESC", :available_at],
        index_opts(database, :kathikon_jobs_claim_index, "state IN ('available', 'retryable')")
      )
    end

    defp scheduled_columns(:mysql), do: [:state, :scheduled_at]
    defp scheduled_columns(_database), do: [:scheduled_at]

    # PostgreSQL and MySQL order events that share an `inserted_at` with the `seq`
    # column. SQLite has no such column and orders by `rowid`. MySQL needs the
    # auto-increment column to be a key, so it is the primary key there and `id` is
    # unique.
    defp create_history(:mysql) do
      create table(:kathikon_history, primary_key: false) do
        add(:seq, :bigserial, primary_key: true)
        add_key(:mysql, :id, 255, null: false)
        add_key(:mysql, :job_id, 255, null: false)
        add(:inserted_at, :utc_datetime_usec, null: false)
        add(:payload, payload_type(:mysql), null: false)
      end

      create(unique_index(:kathikon_history, [:id], name: :kathikon_history_id_index))

      create(
        index(:kathikon_history, [:job_id, :inserted_at, :seq], name: :kathikon_history_job_index)
      )
    end

    defp create_history(database) do
      create table(:kathikon_history, primary_key: false) do
        add(:id, :text, primary_key: true)
        if database == :postgres, do: add(:seq, :bigserial)
        add(:job_id, :text, null: false)
        add(:inserted_at, :utc_datetime_usec, null: false)
        add(:payload, :binary, null: false)
      end

      columns =
        if database == :postgres, do: [:job_id, :inserted_at, :seq], else: [:job_id, :inserted_at]

      create(index(:kathikon_history, columns, name: :kathikon_history_job_index))
    end

    defp create_batches(database) do
      create table(:kathikon_batches, primary_key: false) do
        add_key(database, :batch_id, 255, primary_key: true)
        add_key(database, :parent_job_id, 255, [])
        add_key(database, :status, 32, null: false)
        add(:payload, payload_type(database), null: false)
      end

      create(index(:kathikon_batches, [:parent_job_id], name: :kathikon_batches_parent_index))
    end

    defp create_schedules(database) do
      create table(:kathikon_schedules, primary_key: false) do
        add_key(database, :id, 255, primary_key: true)
        add(:payload, payload_type(database), null: false)
      end
    end

    # MySQL has no advisory lock that ends with the transaction, so a unique insert
    # locks one of these seeded rows instead. See `Kathikon.Storage.Ecto.Dialect.MySQL`.
    defp create_locks(:mysql) do
      create table(:kathikon_locks, primary_key: false) do
        add(:id, :integer, primary_key: true)
      end

      values = Enum.map_join(0..(Dialect.lock_stripes() - 1), ", ", &"(#{&1})")
      execute("INSERT INTO kathikon_locks (id) VALUES #{values}")
    end

    defp create_locks(_database), do: :ok
  end
end
