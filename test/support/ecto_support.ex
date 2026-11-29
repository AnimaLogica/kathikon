if Code.ensure_loaded?(Ecto.Repo) and Code.ensure_loaded?(Postgrex) do
  defmodule Kathikon.TestRepo do
    @moduledoc false
    use Ecto.Repo, otp_app: :kathikon, adapter: Ecto.Adapters.Postgres
  end

  defmodule Kathikon.Test.EctoMigration do
    @moduledoc false
    use Ecto.Migration

    def up, do: Kathikon.Storage.Ecto.Migration.up()
    def down, do: Kathikon.Storage.Ecto.Migration.down()
  end

  defmodule Kathikon.Test.EctoSupport do
    @moduledoc false

    @repo Kathikon.TestRepo
    @tables ~w(kathikon_schedules kathikon_batches kathikon_history kathikon_jobs schema_migrations)

    @doc """
    Creates the test database if needed, starts the repo, and migrates a clean
    schema. Returns `:ok` or `{:error, reason}` when Postgres is unreachable.
    """
    @spec boot() :: :ok | {:error, term()}
    def boot do
      config = Application.fetch_env!(:kathikon, @repo)

      with :ok <- ensure_database(config),
           {:ok, _pid} <- start_repo(),
           :ok <- reset_schema() do
        :ok
      end
    catch
      kind, reason -> {:error, {kind, reason}}
    end

    defp ensure_database(config) do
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

    defp start_repo do
      case @repo.start_link() do
        {:error, {:already_started, pid}} -> {:ok, pid}
        other -> other
      end
    end

    defp reset_schema do
      @repo.query!("DROP TABLE IF EXISTS #{Enum.join(@tables, ", ")}")

      Ecto.Migrator.run(@repo, [{1, Kathikon.Test.EctoMigration}], :up,
        all: true,
        log: false
      )

      :ok
    end
  end
end
