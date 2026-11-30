if Code.ensure_loaded?(Ecto.Migration) do
  defmodule Kathikon.Storage.Ecto.Migration.V1 do
    @moduledoc false

    # Version 1 of the Kathikon schema: the jobs, history, batches, schedules
    # and meta tables, and the lock stripes on MySQL. See
    # `Kathikon.Storage.Ecto.Migration` for the tables and indexes. Later
    # versions add their own module (`V2`, ...) that alters what this one
    # created.

    use Ecto.Migration

    alias Kathikon.Storage.Ecto.Dialect

    # The migration DSL (`create`, `add`, `drop_if_exists`) returns structs that
    # are meant to be ignored.
    @dialyzer {:nowarn_function,
               up: 1,
               down: 1,
               create_jobs: 1,
               create_history: 1,
               create_batches: 1,
               create_schedules: 1,
               create_meta: 1,
               create_locks: 1,
               add_key: 4}

    @doc false
    @spec up(:postgres | :mysql | :sqlite) :: :ok
    def up(database) do
      create_jobs(database)
      create_history(database)
      create_batches(database)
      create_schedules(database)
      create_meta(database)
      create_locks(database)
      :ok
    end

    @doc false
    @spec down(:postgres | :mysql | :sqlite) :: :ok
    def down(_database) do
      drop_if_exists(table(:kathikon_meta))
      drop_if_exists(table(:kathikon_locks))
      drop_if_exists(table(:kathikon_schedules))
      drop_if_exists(table(:kathikon_batches))
      drop_if_exists(table(:kathikon_history))
      drop_if_exists(table(:kathikon_jobs))
      :ok
    end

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

    # `last_fired_at` repeats the schedule's field from the payload so that a
    # claim of a cron run can compare it in SQL.
    defp create_schedules(database) do
      create table(:kathikon_schedules, primary_key: false) do
        add_key(database, :id, 255, primary_key: true)
        add(:last_fired_at, :utc_datetime_usec)
        add(:payload, payload_type(database), null: false)
      end
    end

    # One row per setting. `version` holds the schema version that
    # `Kathikon.Storage.Ecto.Migration` last migrated to.
    defp create_meta(database) do
      create table(:kathikon_meta, primary_key: false) do
        add_key(database, :name, 64, primary_key: true)
        add(:value, :text, null: false)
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
