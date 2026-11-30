if Code.ensure_loaded?(Ecto.Repo) do
  defmodule Kathikon.Storage.Ecto.Dialect.MySQL do
    @moduledoc false

    # MySQL 8 with InnoDB. It has `FOR UPDATE SKIP LOCKED`, but no advisory lock that
    # ends with the transaction, no partial indexes, and no `RETURNING` or
    # `conflict_target` in `insert_all`.

    import Ecto.Query

    alias Kathikon.Storage.Ecto.Dialect

    @behaviour Dialect

    # `SKIP LOCKED` arrived in 8.0.1.
    @minimum_version {8, 0, 1}
    @attempts 3

    @impl true
    def name, do: :mysql

    @impl true
    def check_version(repo) do
      %{rows: [[version]]} = repo.query!("SELECT VERSION()", [])

      cond do
        String.contains?(version, "MariaDB") ->
          {:error,
           "Kathikon.Storage.Ecto supports MySQL 8, not MariaDB. This server is #{version}."}

        parse_version(version) >= @minimum_version ->
          :ok

        true ->
          {:error,
           "Kathikon.Storage.Ecto needs MySQL #{format(@minimum_version)} or newer " <>
             "(for FOR UPDATE SKIP LOCKED), but this is MySQL #{version}."}
      end
    end

    @impl true
    def claim_lock, do: :skip_locked

    @impl true
    def row_lock, do: :update

    # With `state IN ('available', 'retryable')` the claim index cannot return rows in
    # priority order, so MySQL sorts, and `SKIP LOCKED` then locks every claimable row of
    # the queue before the `LIMIT` applies. One query per state reads the index in order
    # and locks only the rows it returns. Each query may return `limit` rows, so a claim
    # can lock twice as many rows as it keeps; the surplus stays locked until the claim
    # commits (see `claimable_jobs/3` in `Kathikon.Storage.Ecto`).
    @impl true
    def claim_state_groups(states), do: Enum.map(states, &[&1])

    # The optimizer can prefer another index with the same leading columns:
    # `kathikon_jobs_list_index` for a claim, `kathikon_jobs_prune_index` for promotion.
    # Those plans sort, and `SKIP LOCKED` then locks every matching row, so concurrent
    # claimers come back nearly empty.
    @impl true
    def index_hint(:claim), do: "FORCE INDEX (kathikon_jobs_claim_index)"
    def index_hint(:scheduled), do: "FORCE INDEX (kathikon_jobs_scheduled_index)"

    # `GET_LOCK` belongs to the connection, not the transaction: a caller that crashes
    # would leave it held on a pooled connection. Instead each fingerprint maps to one
    # of `Dialect.lock_stripes/0` seeded rows of `kathikon_locks`, and the insert locks
    # that row with `SELECT ... FOR UPDATE`. The lock ends with the transaction. Two
    # fingerprints share a row about one time in 256, which only makes them wait.
    #
    # The rows are taken in ascending order, so overlapping callers cannot deadlock.
    @impl true
    def lock_fingerprints(repo, fingerprints) do
      stripes = Dialect.lock_stripes()

      fingerprints
      |> Enum.map(&:erlang.phash2(&1, stripes))
      |> Enum.uniq()
      |> Enum.sort()
      |> Enum.each(fn stripe ->
        repo.query!("SELECT id FROM kathikon_locks WHERE id = ? FOR UPDATE", [stripe])
      end)
    end

    # Every top-level transaction runs at READ COMMITTED. Under InnoDB's default
    # REPEATABLE READ, a scan takes gap locks, so claims, inserts and the update of a
    # claimed row deadlock with each other. At READ COMMITTED only the rows a query
    # returns are locked, and a read after the uniqueness lock sees the latest commit.
    # `SET TRANSACTION` applies to the next transaction of the connection, so the
    # connection is held for both statements.
    #
    # InnoDB rolls back the whole transaction on a deadlock, and a lock wait that
    # times out leaves it to the caller. Both are worth another attempt. A nested call
    # joins the outer transaction, so only the outermost call sets the level and retries.
    @impl true
    def transaction(repo, fun) do
      if repo.in_transaction?(),
        do: repo.transaction(fun),
        else: transact(repo, fun, @attempts)
    end

    defp transact(repo, fun, attempts) do
      repo.checkout(fn ->
        repo.query!("SET TRANSACTION ISOLATION LEVEL READ COMMITTED", [])
        repo.transaction(fun)
      end)
    rescue
      error ->
        if attempts > 1 and deadlock?(error),
          do: transact(repo, fun, attempts - 1),
          else: reraise(error, __STACKTRACE__)
    end

    # With `on_conflict: :nothing`, MySQL counts a duplicate row as affected, so the
    # count cannot tell `:inserted` from `:exists`. A plain insert raises on a
    # duplicate key, and in MySQL that does not abort the transaction.
    @impl true
    def insert_row(repo, schema, row) do
      repo.insert_all(schema, [row])
      :inserted
    rescue
      error ->
        if duplicate?(error), do: :exists, else: reraise(error, __STACKTRACE__)
    end

    # No `RETURNING`: look up which ids exist, insert the rest in one statement, and
    # fall back to one row at a time if another writer got there first (or the chunk
    # repeats an id).
    @impl true
    def insert_new_ids(repo, schema, rows) do
      ids = Enum.map(rows, & &1.id)
      existing = repo.all(from(r in schema, where: r.id in ^ids, select: r.id)) |> MapSet.new()
      fresh = Enum.reject(rows, &MapSet.member?(existing, &1.id))
      insert_fresh(repo, schema, fresh)
    end

    defp insert_fresh(_repo, _schema, []), do: []

    defp insert_fresh(repo, schema, rows) do
      repo.insert_all(schema, rows)
      Enum.map(rows, & &1.id)
    rescue
      error ->
        if duplicate?(error),
          do: one_by_one(repo, schema, rows),
          else: reraise(error, __STACKTRACE__)
    end

    defp one_by_one(repo, schema, rows) do
      for row <- rows, insert_row(repo, schema, row) == :inserted, do: row.id
    end

    # MySQL has no conflict target: any unique key that matches triggers the update,
    # and these tables have only the primary key.
    @impl true
    def upsert_opts(fields, _conflict_target), do: [on_conflict: {:replace, fields}]

    # The checks use MySQL's numeric error codes. MyXQL fills in `mysql.name` only for
    # the codes it knows, and a deadlock arrives with `name: nil`.
    @lock_wait_timeout 1205
    @deadlock 1213
    @duplicate_entry 1062
    @no_such_table 1146

    @impl true
    def deadlock?(%{__struct__: MyXQL.Error, mysql: %{code: code}})
        when code in [@deadlock, @lock_wait_timeout],
        do: true

    def deadlock?(_error), do: false

    @impl true
    def missing_table?(%{__struct__: MyXQL.Error, mysql: %{code: @no_such_table}}), do: true
    def missing_table?(_error), do: false

    @impl true
    def history_order_column, do: "seq"

    defp duplicate?(%{__struct__: MyXQL.Error, mysql: %{code: @duplicate_entry}}), do: true
    defp duplicate?(_error), do: false

    defp parse_version(version) do
      [major, minor, patch] =
        ~r/^(\d+)\.(\d+)\.(\d+)/
        |> Regex.run(version, capture: :all_but_first)
        |> Enum.map(&String.to_integer/1)

      {major, minor, patch}
    end

    defp format({major, minor, patch}), do: "#{major}.#{minor}.#{patch}"
  end
end
