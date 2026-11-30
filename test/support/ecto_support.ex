if Code.ensure_loaded?(Ecto.Repo) do
  if Code.ensure_loaded?(Postgrex) do
    defmodule Kathikon.TestRepo.Postgres do
      @moduledoc false
      use Ecto.Repo, otp_app: :kathikon, adapter: Ecto.Adapters.Postgres
    end
  end

  if Code.ensure_loaded?(MyXQL) do
    defmodule Kathikon.TestRepo.MySQL do
      @moduledoc false
      use Ecto.Repo, otp_app: :kathikon, adapter: Ecto.Adapters.MyXQL
    end
  end

  if Code.ensure_loaded?(Ecto.Adapters.SQLite3) do
    defmodule Kathikon.TestRepo.SQLite do
      @moduledoc false
      use Ecto.Repo, otp_app: :kathikon, adapter: Ecto.Adapters.SQLite3
    end
  end

  defmodule Kathikon.Test.EctoMigration do
    @moduledoc false
    use Ecto.Migration

    def up, do: Kathikon.Storage.Ecto.Migration.up()
    def down, do: Kathikon.Storage.Ecto.Migration.down()
  end

  defmodule Kathikon.Test.EctoSupport do
    @moduledoc false

    @tables ~w(kathikon_schedules kathikon_batches kathikon_history kathikon_jobs kathikon_locks kathikon_meta schema_migrations)

    @doc "The adapter the suite runs against: `:postgres`, `:mysql` or `:sqlite`."
    @spec adapter() :: :postgres | :mysql | :sqlite
    def adapter, do: Application.fetch_env!(:kathikon, :test_adapter)

    @doc "The repo of `adapter/0`."
    @spec repo() :: module()
    def repo, do: Application.fetch_env!(:kathikon, :repo)

    @doc """
    Creates the test database if needed, starts the repo, and migrates a clean
    schema. Returns `:ok` or `{:error, reason}` when the database is unreachable.
    """
    @spec boot() :: :ok | {:error, term()}
    def boot do
      config = Application.fetch_env!(:kathikon, repo())

      with :ok <- ensure_database(adapter(), config),
           {:ok, _pid} <- start_repo(),
           :ok <- reset_schema() do
        :ok
      end
    catch
      kind, reason -> {:error, {kind, reason}}
    end

    @doc """
    Runs raw SQL on the test repo. Write placeholders as `$1`, `$2`: they become `?` on
    MySQL and SQLite.
    """
    @spec query!(String.t(), list()) :: map()
    def query!(sql, params \\ []), do: repo().query!(portable(sql), params)

    @doc "Like `query!/2` but returns the `{:ok, result} | {:error, error}` tuple."
    @spec query(String.t(), list()) :: {:ok, map()} | {:error, Exception.t()}
    def query(sql, params \\ []), do: repo().query(portable(sql), params)

    @doc "Names of the indexes on `table`."
    @spec index_names(String.t()) :: [String.t()]
    def index_names(table) do
      sql =
        case adapter() do
          :postgres ->
            "SELECT indexname FROM pg_indexes WHERE tablename = '#{table}'"

          :mysql ->
            "SELECT DISTINCT index_name FROM information_schema.statistics " <>
              "WHERE table_schema = DATABASE() AND table_name = '#{table}'"

          :sqlite ->
            "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = '#{table}'"
        end

      repo().query!(sql).rows |> List.flatten() |> Enum.sort()
    end

    @doc "Whether `table` exists."
    @spec table_exists?(String.t()) :: boolean()
    def table_exists?(table), do: match?({:ok, _}, repo().query("SELECT 1 FROM #{table} LIMIT 0"))

    @doc "A timestamp column value as a `NaiveDateTime`, whatever the driver returns."
    @spec to_naive(NaiveDateTime.t() | DateTime.t() | String.t()) :: NaiveDateTime.t()
    def to_naive(%NaiveDateTime{} = value), do: value
    def to_naive(%DateTime{} = value), do: DateTime.to_naive(value)

    def to_naive(value) when is_binary(value) do
      value |> String.trim_trailing("Z") |> NaiveDateTime.from_iso8601!()
    end

    defp portable(sql) do
      if adapter() == :postgres, do: sql, else: Regex.replace(~r/\$\d+/, sql, "?")
    end

    defp ensure_database(:postgres, config) do
      database = Keyword.fetch!(config, :database)

      admin =
        config
        |> Keyword.take([:username, :password, :hostname, :port, :socket_dir])
        |> Keyword.put(:database, "postgres")
        |> Keyword.put(:backoff_type, :stop)
        |> Keyword.put(:pool_size, 1)

      {:ok, conn} = Postgrex.start_link(admin)

      try do
        case Postgrex.query(conn, ~s(CREATE DATABASE "#{database}"), []) do
          {:ok, _} -> :ok
          {:error, %Postgrex.Error{postgres: %{code: :duplicate_database}}} -> :ok
          {:error, reason} -> {:error, reason}
        end
      after
        GenServer.stop(conn)
      end
    end

    defp ensure_database(:mysql, config) do
      database = Keyword.fetch!(config, :database)

      admin =
        config
        |> Keyword.take([:username, :password, :hostname, :port, :socket])
        |> Keyword.put(:backoff_type, :stop)
        |> Keyword.put(:pool_size, 1)

      {:ok, conn} = MyXQL.start_link(admin)

      try do
        case MyXQL.query(
               conn,
               "CREATE DATABASE IF NOT EXISTS `#{database}` CHARACTER SET utf8mb4",
               []
             ) do
          {:ok, _} -> :ok
          {:error, reason} -> {:error, reason}
        end
      after
        GenServer.stop(conn)
      end
    end

    defp ensure_database(:sqlite, config) do
      path = Keyword.fetch!(config, :database)
      File.mkdir_p!(Path.dirname(path))
      for file <- [path, path <> "-wal", path <> "-shm"], do: File.rm(file)

      # Switch the new file to WAL once, before the pool opens its connections. When
      # they each do it at the same moment, some fail with "database is locked".
      {:ok, conn} = Exqlite.Sqlite3.open(path)
      :ok = Exqlite.Sqlite3.execute(conn, "PRAGMA journal_mode=WAL")
      :ok = Exqlite.Sqlite3.close(conn)
      :ok
    end

    defp start_repo do
      case repo().start_link() do
        {:error, {:already_started, pid}} -> {:ok, pid}
        other -> other
      end
    end

    defp reset_schema do
      for table <- @tables, do: repo().query!("DROP TABLE IF EXISTS #{table}")

      Ecto.Migrator.run(repo(), [{1, Kathikon.Test.EctoMigration}], :up,
        all: true,
        log: false
      )

      :ok
    end
  end
end
