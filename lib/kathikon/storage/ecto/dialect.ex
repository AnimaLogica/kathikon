if Code.ensure_loaded?(Ecto.Repo) do
  defmodule Kathikon.Storage.Ecto.Dialect do
    @moduledoc false

    # Everything in `Kathikon.Storage.Ecto` that depends on the database goes through
    # this behaviour. The query DSL, `insert_all`, `update_all` and `delete_all` are
    # portable and stay in the backend. Locks, raw SQL, error structs and a few write
    # semantics are not, so each database implements them here.
    #
    # The dialect comes from the repo's adapter: `for_repo/1`.

    @type repo :: module()
    @type row :: map()

    @doc "Short name of the database: `:postgres`, `:mysql` or `:sqlite`."
    @callback name() :: :postgres | :mysql | :sqlite

    @doc "Refuses a server too old for the backend. Called from `setup/0`."
    @callback check_version(repo()) :: :ok | {:error, String.t()}

    @doc """
    Row lock for claims and promotion: `:skip_locked` (`FOR UPDATE SKIP LOCKED`), or
    `nil` when the database has no row locks.
    """
    @callback claim_lock() :: :skip_locked | nil

    @doc """
    Row lock for a read that is followed by a write: `:update` (`FOR UPDATE`), or `nil`.
    """
    @callback row_lock() :: :update | nil

    @doc """
    Splits the claimable states into the groups a claim queries one after another. A
    claim locks and reads each group up to the limit, and the backend keeps the best
    `limit` rows overall.

    One group is the normal case. MySQL locks every row that matches the `WHERE` clause
    when it has to sort the result, so it needs one index-ordered query per state.
    """
    @callback claim_state_groups([String.t()]) :: [[String.t()]]

    @doc """
    An index hint for a locking query, or `nil`. `:claim` is the query behind a claim and
    `:scheduled` the one behind promotion.

    Both are only safe to run concurrently when the database reads the rows in order from
    an index. MySQL chooses its index from statistics, and a choice that needs a sort
    makes `SKIP LOCKED` lock every matching row. MySQL pins the index.
    """
    @callback index_hint(:claim | :scheduled) :: String.t() | nil

    @doc """
    Takes the uniqueness lock of each fingerprint, already unique and sorted, for the
    rest of the current transaction.
    """
    @callback lock_fingerprints(repo(), [String.t()]) :: :ok

    @doc """
    Runs `fun` in a transaction and returns `{:ok, value}` or `{:error, reason}`, as
    `c:Ecto.Repo.transaction/2` does.
    """
    @callback transaction(repo(), (-> term())) :: {:ok, term()} | {:error, term()}

    @doc "Inserts one row. `:exists` when the primary key is taken."
    @callback insert_row(repo(), module(), row()) :: :inserted | :exists

    @doc """
    Inserts `rows`, skipping those whose primary key exists, and returns the ids that
    were inserted.
    """
    @callback insert_new_ids(repo(), module(), [row()]) :: [String.t()]

    @doc "Options for an `insert_all` that replaces `fields` of a row with the same key."
    @callback upsert_opts(fields :: [atom()], conflict_target :: atom()) :: keyword()

    @doc "Whether the driver error is a deadlock that is worth retrying."
    @callback deadlock?(Exception.t()) :: boolean()

    @doc "Whether the driver error says a table does not exist."
    @callback missing_table?(Exception.t()) :: boolean()

    @doc "Column that orders history events that share an `inserted_at`."
    @callback history_order_column() :: String.t()

    @adapters %{
      Ecto.Adapters.Postgres => Kathikon.Storage.Ecto.Dialect.Postgres,
      Ecto.Adapters.MyXQL => Kathikon.Storage.Ecto.Dialect.MySQL,
      Ecto.Adapters.SQLite3 => Kathikon.Storage.Ecto.Dialect.SQLite
    }

    @lock_stripes 256

    @doc """
    Number of rows in `kathikon_locks`, the table MySQL locks to serialize unique
    inserts. The migration seeds this many rows.
    """
    @spec lock_stripes() :: 256
    def lock_stripes, do: @lock_stripes

    @doc """
    Returns the dialect module for the adapter of `repo`. Raises `ArgumentError` for an
    adapter Kathikon does not support.
    """
    @spec for_repo(repo()) :: module()
    def for_repo(repo) do
      adapter = repo.__adapter__()

      case Map.fetch(@adapters, adapter) do
        {:ok, dialect} ->
          dialect

        :error ->
          raise ArgumentError,
                "Kathikon.Storage.Ecto does not support #{inspect(adapter)}. " <>
                  "Supported adapters: #{@adapters |> Map.keys() |> Enum.map_join(", ", &inspect/1)}."
      end
    end
  end
end
