if Code.ensure_loaded?(Ecto.Repo) do
  defmodule Kathikon.Storage.Ecto.Dialect.SQLite do
    @moduledoc false

    # SQLite has one writer at a time and no row locks. Every Kathikon transaction
    # begins with `BEGIN IMMEDIATE`, which takes the write lock up front, so write
    # transactions queue up behind each other (up to the repo's `busy_timeout`). That
    # replaces the claim lock and the uniqueness lock: nothing can interleave with a
    # claim or with a conflict check followed by an insert.
    #
    # Without `IMMEDIATE`, a transaction that reads first and writes later fails with
    # `SQLITE_BUSY` as soon as another writer commits in between.

    @behaviour Kathikon.Storage.Ecto.Dialect

    @minimum_version {3, 35, 0}

    @impl true
    def name, do: :sqlite

    # `RETURNING`, which `insert_new_ids/3` uses, arrived in 3.35.
    @impl true
    def check_version(repo) do
      %{rows: [[version]]} = repo.query!("SELECT sqlite_version()", [])

      if parse_version(version) >= @minimum_version do
        :ok
      else
        {:error,
         "Kathikon.Storage.Ecto needs SQLite #{format(@minimum_version)} or newer, " <>
           "but this is SQLite #{version}."}
      end
    end

    @impl true
    def claim_lock, do: nil

    @impl true
    def row_lock, do: nil

    @impl true
    def claim_state_groups(states), do: [states]

    @impl true
    def index_hint(_query), do: nil

    @impl true
    def lock_fingerprints(_repo, _fingerprints), do: :ok

    @impl true
    def transaction(repo, fun), do: repo.transaction(fun, mode: :immediate)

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

    # A busy database is waited for (`busy_timeout`), not aborted, so there is no
    # deadlock to retry.
    @impl true
    def deadlock?(_error), do: false

    @impl true
    def missing_table?(%{__struct__: Exqlite.Error, message: message}) when is_binary(message),
      do: message =~ "no such table"

    def missing_table?(_error), do: false

    @impl true
    def history_order_column, do: "rowid"

    defp parse_version(version) do
      [major, minor, patch] =
        version
        |> String.split(".")
        |> Enum.map(&(&1 |> Integer.parse() |> elem(0)))
        |> Kernel.++([0, 0])
        |> Enum.take(3)

      {major, minor, patch}
    end

    defp format({major, minor, patch}), do: "#{major}.#{minor}.#{patch}"
  end
end
