if Code.ensure_loaded?(Ecto.Repo) do
  defmodule Kathikon.Storage.Ecto.Dialect.Postgres do
    @moduledoc false

    @behaviour Kathikon.Storage.Ecto.Dialect

    @impl true
    def name, do: :postgres

    @impl true
    def check_version(_repo), do: :ok

    @impl true
    def claim_lock, do: :skip_locked

    @impl true
    def row_lock, do: :update

    @impl true
    def claim_state_groups(states), do: [states]

    @impl true
    def index_hint(_query), do: nil

    # A transaction-scoped advisory lock per fingerprint. Inserts with the same
    # fingerprint wait for each other, and nothing else does.
    @impl true
    def lock_fingerprints(repo, fingerprints) do
      Enum.each(fingerprints, fn fingerprint ->
        repo.query!("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", [fingerprint])
      end)
    end

    @impl true
    def transaction(repo, fun), do: repo.transaction(fun)

    # The conflict clause keeps a duplicate id from raising and aborting the whole
    # PostgreSQL transaction.
    @impl true
    def insert_row(repo, schema, row) do
      case repo.insert_all(schema, [row], on_conflict: :nothing) do
        {1, _} -> :inserted
        {0, _} -> :exists
      end
    end

    @impl true
    def insert_new_ids(repo, schema, rows) do
      {_count, returned} = repo.insert_all(schema, rows, on_conflict: :nothing, returning: [:id])
      Enum.map(returned, & &1.id)
    end

    @impl true
    def upsert_opts(fields, conflict_target) do
      [on_conflict: {:replace, fields}, conflict_target: conflict_target]
    end

    @impl true
    def deadlock?(%{__struct__: Postgrex.Error, postgres: %{code: :deadlock_detected}}),
      do: true

    def deadlock?(_error), do: false

    @impl true
    def missing_table?(%{__struct__: Postgrex.Error, postgres: %{code: :undefined_table}}),
      do: true

    def missing_table?(_error), do: false

    @impl true
    def history_order_column, do: "seq"
  end
end
