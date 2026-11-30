if Code.ensure_loaded?(Ecto.Migration) do
  defmodule Kathikon.Storage.Ecto.Migration do
    @moduledoc """
    Creates, upgrades and drops the tables used by `Kathikon.Storage.Ecto`.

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

    `up/1` and `down/1` use the Ecto migration DSL, so they run only inside a migration
    (`Ecto.Migrator` supplies the runner). They have no doctests for that reason. A test
    in Kathikon's suite compiles the example above from this documentation and runs it
    with `Ecto.Migrator`.

    ## Versions

    The schema is versioned. The current version is 1 (`current_version/0`). The
    version an install has reached is stored in the `kathikon_meta` table, and
    Kathikon checks it when it starts: when it is lower than the
    version the code needs, Kathikon refuses to start and names the migration to run.

    `up/1` migrates from the stored version up to `:version` (default: the current
    version), running only the steps that are missing, so running it again does
    nothing. `down/1` undoes the steps from the stored version down to `:version`
    (default 1, which drops every table).

    When a later Kathikon release needs a new version, it says so in its changelog.
    Add a new migration in your app that pins the version, so the migration keeps
    doing the same thing when you upgrade Kathikon again:

    ```elixir
    defmodule MyApp.Repo.Migrations.UpgradeKathikonToV2 do
      use Ecto.Migration

      def up, do: Kathikon.Storage.Ecto.Migration.up(version: 2)
      def down, do: Kathikon.Storage.Ecto.Migration.down(version: 2)
    end
    ```

    Your first migration can call `up/0` without a version, as above, or pin
    `up(version: 1)`.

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
        (text, primary key), `last_fired_at` (`utc_datetime_usec`, the time the
        schedule last created a job, or `NULL`) and `payload` (`bytea`, not null).
      * `kathikon_meta` - settings of the schema. Columns: `name` (text, primary key)
        and `value` (text, not null). The row `version` holds the schema version.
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
        `unique_fingerprint`, `job_id`, `status`, and `name` in `kathikon_meta`) are
        `varchar` with the `utf8mb4_bin`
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
    alias Kathikon.Storage.Ecto.Migration.V1

    @current_version 1
    @steps %{1 => V1}

    # The migration DSL (`execute`) returns values that are meant to be ignored.
    # `current_version/0` is typed as any version, not only today's.
    @dialyzer {:nowarn_function, up: 1, down: 1, record_version: 1, current_version: 0}

    @doc """
    The schema version this release of Kathikon needs.

    ## Examples

        iex> Kathikon.Storage.Ecto.Migration.current_version()
        1
    """
    @spec current_version() :: pos_integer()
    def current_version, do: @current_version

    @doc """
    Creates or upgrades the Kathikon tables, up to a schema version.

    Call it from the `up/0` of a migration in your app. It runs the Ecto migration DSL,
    so it works only while `Ecto.Migrator` runs a migration. See the module
    documentation for the tables, columns and indexes.

    ## Options

      * `:version` - the version to migrate to, from 1 to `current_version/0`.
        Default `current_version/0`.

    ## Returns

    `:ok`. When the stored version is already at or above `:version`, it does nothing.

    ## Raises

      * `ArgumentError` when `:version` is not between 1 and `current_version/0`, or
        the repo's adapter is not supported.
      * The database error when a table of a step already exists, for example tables
        left from an install that did not record its version.

    ```elixir
    def up, do: Kathikon.Storage.Ecto.Migration.up()
    ```
    """
    @spec up(keyword()) :: :ok
    def up(opts \\ []) do
      target = version!(opts, @current_version)
      database = database()
      from = migrated_version(repo())

      if from < target do
        Enum.each((from + 1)..target//1, &step(&1).up(database))
        record_version(target)
      end

      :ok
    end

    @doc """
    Undoes the Kathikon schema steps from the stored version down to a version.

    Call it from the `down/0` of the migration that calls `up/1`. Like `up/1`, it works
    only inside a migration.

    ## Options

      * `:version` - the lowest version to undo, from 1 to `current_version/0`. The
        schema is left at the version below it. Default `1`, which drops every Kathikon
        table with all its rows.

    ## Returns

    `:ok`. With `version: 1` the jobs, history, batches and schedules are lost. The
    tables are dropped with `drop_if_exists`, so it also succeeds when some tables are
    already gone.

    ## Raises

    `ArgumentError` when `:version` is not between 1 and `current_version/0`.

    ```elixir
    def down, do: Kathikon.Storage.Ecto.Migration.down()
    ```
    """
    @spec down(keyword()) :: :ok
    def down(opts \\ []) do
      target = version!(opts, 1)
      database = database()
      # With no recorded version, undo from `target` anyway, so a half-created
      # schema can still be dropped.
      from = max(migrated_version(repo()), target)

      Enum.each(from..target//-1, &step(&1).down(database))
      if target > 1, do: record_version(target - 1)
      :ok
    end

    @doc false
    # The schema version recorded in `kathikon_meta`, or 0 when the table or the
    # row is missing. Works inside and outside a migration.
    @spec migrated_version(module()) :: non_neg_integer()
    def migrated_version(repo) do
      if meta_table?(repo, Dialect.for_repo(repo).name()) do
        case repo.query!("SELECT value FROM kathikon_meta WHERE name = 'version'", [], log: false) do
          %{rows: [[value]]} -> String.to_integer(value)
          _ -> 0
        end
      else
        0
      end
    end

    defp version!(opts, default) do
      case Keyword.get(opts, :version, default) do
        version when is_integer(version) and version in 1..@current_version//1 ->
          version

        other ->
          raise ArgumentError,
                "expected :version to be an integer from 1 to #{@current_version}, " <>
                  "got: #{inspect(other)}"
      end
    end

    defp step(version), do: Map.fetch!(@steps, version)

    defp database, do: Dialect.for_repo(repo()).name()

    # The DSL runs these after the steps' table changes, in order.
    defp record_version(version) do
      execute("DELETE FROM kathikon_meta WHERE name = 'version'")
      execute("INSERT INTO kathikon_meta (name, value) VALUES ('version', '#{version}')")
    end

    # A failed query aborts a PostgreSQL transaction, and a migration runs in one,
    # so the table is looked up in the catalog instead of queried.
    defp meta_table?(repo, :postgres) do
      %{rows: [[found]]} =
        repo.query!("SELECT to_regclass('kathikon_meta') IS NOT NULL", [], log: false)

      found
    end

    defp meta_table?(repo, :mysql) do
      %{rows: [[count]]} =
        repo.query!(
          "SELECT COUNT(*) FROM information_schema.tables " <>
            "WHERE table_schema = DATABASE() AND table_name = 'kathikon_meta'",
          [],
          log: false
        )

      count > 0
    end

    defp meta_table?(repo, :sqlite) do
      %{rows: [[count]]} =
        repo.query!(
          "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'kathikon_meta'",
          [],
          log: false
        )

      count > 0
    end
  end
end
