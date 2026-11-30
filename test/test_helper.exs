ExUnit.start()

Mox.defmock(Kathikon.Storage.Mock, for: Kathikon.Storage)
Mox.defmock(Kathikon.Scheduler.Quantum.Mock, for: Kathikon.Scheduler.Quantum.Scheduler)
Mox.defmock(Kathikon.Storage.Mnesia.Context.Mock, for: Kathikon.Storage.Mnesia.Context)

ecto_suite? = System.get_env("KATHIKON_TEST_STORAGE") == "ecto"
adapter = Application.get_env(:kathikon, :test_adapter, :postgres)

ecto_result =
  if Code.ensure_loaded?(Kathikon.Test.EctoSupport) do
    Kathikon.Test.EctoSupport.boot()
  else
    {:error, :ecto_not_available}
  end

# Tags that name a database feature. A test tagged `:postgres_only` runs only on
# PostgreSQL, `:mysql_only` runs only on MySQL, and `:row_locks` needs row locks, which SQLite does not have.
adapter_excludes =
  case adapter do
    :postgres -> [:mysql_only]
    :mysql -> [:postgres_only]
    :sqlite -> [:postgres_only, :mysql_only, :row_locks]
  end

cond do
  ecto_suite? and ecto_result != :ok ->
    raise "KATHIKON_TEST_STORAGE=ecto needs #{adapter}: #{inspect(ecto_result)}"

  ecto_suite? ->
    Application.put_env(:kathikon, :storage_backend, Kathikon.Storage.Ecto)
    {:ok, _} = Kathikon.Runtime.start_link()
    # Tests that exercise Mnesia internals cannot run here. The storage contract
    # runs against both backends in the normal run.
    ExUnit.configure(
      exclude: [:mnesia_only, :storage_contract, :ecto_isolated] ++ adapter_excludes
    )

  ecto_result == :ok ->
    Application.put_env(:kathikon, :storage_backend, Kathikon.Storage.Mnesia)
    ExUnit.configure(exclude: adapter_excludes)

  true ->
    IO.puts("Skipping :ecto tests, #{adapter} is unavailable: #{inspect(ecto_result)}")
    ExUnit.configure(exclude: [:ecto])
    Application.put_env(:kathikon, :storage_backend, Kathikon.Storage.Mnesia)
end
