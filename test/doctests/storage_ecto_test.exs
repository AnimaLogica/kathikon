defmodule Kathikon.Doctests.StorageEctoTest do
  use Kathikon.DocCase

  @moduletag :ecto

  alias Kathikon.Storage.Ecto, as: EctoStorage

  setup do
    :ok = EctoStorage.setup()
    :ok = EctoStorage.clear_jobs!()
    on_exit(fn -> EctoStorage.clear_jobs!() end)
  end

  doctest EctoStorage
end

defmodule Kathikon.Doctests.StorageEctoMigrationTest do
  # `Migration.up/0` and `down/0` only run inside `Ecto.Migrator`, so they have no
  # doctests. This runs the migration module that the moduledoc shows.
  use ExUnit.Case, async: false

  # Drops tables, so it cannot share a database with live dispatchers.
  @moduletag :ecto
  @moduletag :ecto_isolated

  alias Ecto.Adapters.SQL
  alias Kathikon.Test.EctoMigration

  @tables ~w(kathikon_jobs kathikon_history kathikon_batches kathikon_schedules)

  defp migrate(module, version, direction) do
    Ecto.Migrator.run(Kathikon.TestRepo, [{version, module}], direction,
      all: true,
      log: false
    )
  end

  defp existing_tables do
    %{rows: rows} =
      SQL.query!(
        Kathikon.TestRepo,
        "SELECT table_name FROM information_schema.tables " <>
          "WHERE table_schema = current_schema() AND table_name = ANY($1)",
        [@tables]
      )

    rows |> List.flatten() |> Enum.sort()
  end

  defp doc_example do
    {:docs_v1, _, _, _, %{"en" => moduledoc}, _, _} =
      Code.fetch_docs(Kathikon.Storage.Ecto.Migration)

    [code] =
      ~r/```elixir\n(.*?)```/s
      |> Regex.scan(moduledoc, capture: :all_but_first)
      |> List.flatten()
      |> Enum.filter(&String.contains?(&1, "defmodule MyApp.Repo.Migrations.AddKathikon"))

    String.trim_trailing(code)
  end

  test "the migration shown in the docs is formatted and compiles cleanly" do
    code = doc_example()
    assert code |> Code.format_string!() |> IO.iodata_to_binary() == code

    {[{module, _}], diagnostics} = Code.with_diagnostics(fn -> Code.compile_string(code) end)
    assert diagnostics == []
    assert module == MyApp.Repo.Migrations.AddKathikon
    assert function_exported?(module, :up, 0)
    assert function_exported?(module, :down, 0)

    :code.purge(module)
    :code.delete(module)
  end

  test "the migration shown in the docs creates and drops the tables" do
    [{module, _}] = Code.compile_string(doc_example())

    # Tables normally come from the test suite's own migration; swap them out for the
    # documented one, then put the suite's migration back.
    on_exit(fn ->
      Ecto.Migrator.run(Kathikon.TestRepo, [{1, EctoMigration}], :up, all: true, log: false)
      :code.purge(module)
      :code.delete(module)
    end)

    assert migrate(EctoMigration, 1, :down) == [1]
    assert existing_tables() == []

    assert migrate(module, 2, :up) == [2]
    assert existing_tables() == Enum.sort(@tables)

    assert migrate(module, 2, :down) == [2]
    assert existing_tables() == []
  end
end
