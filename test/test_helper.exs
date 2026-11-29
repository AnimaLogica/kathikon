ExUnit.start()

Mox.defmock(Kathikon.Storage.Mock, for: Kathikon.Storage)
Mox.defmock(Kathikon.Scheduler.Quantum.Mock, for: Kathikon.Scheduler.Quantum.Scheduler)
Mox.defmock(Kathikon.Storage.Mnesia.Context.Mock, for: Kathikon.Storage.Mnesia.Context)

ecto_suite? = System.get_env("KATHIKON_TEST_STORAGE") == "ecto"

ecto_result =
  if Code.ensure_loaded?(Kathikon.Test.EctoSupport) do
    Kathikon.Test.EctoSupport.boot()
  else
    {:error, :ecto_not_available}
  end

cond do
  ecto_suite? and ecto_result != :ok ->
    raise "KATHIKON_TEST_STORAGE=ecto needs Postgres: #{inspect(ecto_result)}"

  ecto_suite? ->
    Application.put_env(:kathikon, :storage_backend, Kathikon.Storage.Ecto)
    {:ok, _} = Kathikon.Runtime.start_link()
    # Tests that exercise Mnesia internals cannot run here. The storage contract
    # runs against both backends in the normal run.
    ExUnit.configure(exclude: [:mnesia_only, :storage_contract, :ecto_isolated])

  ecto_result == :ok ->
    Application.put_env(:kathikon, :storage_backend, Kathikon.Storage.Mnesia)

  true ->
    IO.puts("Skipping :ecto tests, Postgres is unavailable: #{inspect(ecto_result)}")
    ExUnit.configure(exclude: [:ecto])
    Application.put_env(:kathikon, :storage_backend, Kathikon.Storage.Mnesia)
end
