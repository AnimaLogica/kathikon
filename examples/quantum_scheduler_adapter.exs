# Quantum scheduler adapter: shows the errors the adapter returns until it is
# configured. The adapter needs the optional :quantum dependency.
#
# Run: mix run examples/quantum_scheduler_adapter.exs

defmodule Example.CronWorker do
  use Kathikon.Worker

  @impl true
  def perform(_job), do: :ok
end

IO.puts("""
Configure the adapter before use:

  config :kathikon,
    scheduler: Kathikon.Scheduler.Quantum,
    quantum_scheduler: MyApp.KathikonScheduler

Until then schedule_recurring/3 returns an error:
  {:error, :quantum_not_available}            the :quantum dependency is not loaded
  {:error, :quantum_scheduler_not_configured} :quantum_scheduler is not set
  {:error, :quantum_scheduler_not_loaded}     the configured module cannot be loaded
""")

IO.inspect(Kathikon.Scheduler.Quantum.schedule_recurring(Example.CronWorker, %{}, cron: "0 * * * *"))
