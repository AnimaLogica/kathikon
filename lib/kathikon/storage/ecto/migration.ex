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
        enforced with advisory locks.
      * `kathikon_jobs_batch_index` on `(batch_id)`, partial on `batch_id IS NOT NULL`.

    On the other tables: `kathikon_history_job_index` on `(job_id, inserted_at, seq)` and
    `kathikon_batches_parent_index` on `(parent_job_id)`.
    """

    use Ecto.Migration

    # The migration DSL (`create`, `add`, `drop_if_exists`) returns structs that
    # are meant to be ignored.
    @dialyzer {:nowarn_function,
               up: 0,
               down: 0,
               create_jobs: 0,
               create_history: 0,
               create_batches: 0,
               create_schedules: 0}

    @doc """
    Creates the four Kathikon tables and their indexes.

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
      create_jobs()
      create_history()
      create_batches()
      create_schedules()
      :ok
    end

    @doc """
    Drops the four Kathikon tables with their indexes and all their rows.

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
      drop_if_exists(table(:kathikon_schedules))
      drop_if_exists(table(:kathikon_batches))
      drop_if_exists(table(:kathikon_history))
      drop_if_exists(table(:kathikon_jobs))
      :ok
    end

    defp create_jobs do
      create table(:kathikon_jobs, primary_key: false) do
        add(:id, :text, primary_key: true)
        add(:queue, :text, null: false)
        add(:worker, :text, null: false)
        add(:state, :text, null: false)
        add(:priority, :integer, null: false, default: 0)
        add(:available_at, :utc_datetime_usec)
        add(:scheduled_at, :utc_datetime_usec)
        add(:inserted_at, :utc_datetime_usec, null: false)
        add(:finished_at, :utc_datetime_usec)
        add(:batch_id, :text)
        add(:parent_job_id, :text)
        add(:unique_fingerprint, :text)
        add(:payload, :binary, null: false)
      end

      create(
        index(:kathikon_jobs, [:queue, "priority DESC", :available_at],
          name: :kathikon_jobs_claim_index,
          where: "state IN ('available', 'retryable')"
        )
      )

      create(
        index(:kathikon_jobs, [:scheduled_at],
          name: :kathikon_jobs_scheduled_index,
          where: "state = 'scheduled'"
        )
      )

      create(index(:kathikon_jobs, [:state, :finished_at], name: :kathikon_jobs_prune_index))

      create(
        index(:kathikon_jobs, [:queue, :state, :inserted_at], name: :kathikon_jobs_list_index)
      )

      create(
        index(:kathikon_jobs, [:unique_fingerprint, :inserted_at],
          name: :kathikon_jobs_unique_index,
          where: "unique_fingerprint IS NOT NULL"
        )
      )

      create(
        index(:kathikon_jobs, [:batch_id],
          name: :kathikon_jobs_batch_index,
          where: "batch_id IS NOT NULL"
        )
      )
    end

    defp create_history do
      create table(:kathikon_history, primary_key: false) do
        add(:id, :text, primary_key: true)
        add(:seq, :bigserial)
        add(:job_id, :text, null: false)
        add(:inserted_at, :utc_datetime_usec, null: false)
        add(:payload, :binary, null: false)
      end

      create(
        index(:kathikon_history, [:job_id, :inserted_at, :seq], name: :kathikon_history_job_index)
      )
    end

    defp create_batches do
      create table(:kathikon_batches, primary_key: false) do
        add(:batch_id, :text, primary_key: true)
        add(:parent_job_id, :text)
        add(:status, :text, null: false)
        add(:payload, :binary, null: false)
      end

      create(index(:kathikon_batches, [:parent_job_id], name: :kathikon_batches_parent_index))
    end

    defp create_schedules do
      create table(:kathikon_schedules, primary_key: false) do
        add(:id, :text, primary_key: true)
        add(:payload, :binary, null: false)
      end
    end
  end
end
