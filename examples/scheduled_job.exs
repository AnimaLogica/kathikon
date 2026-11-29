# Scheduled jobs: run a job at a given time and after a delay.
#
# Run: mix run examples/scheduled_job.exs

{:ok, _} = Application.ensure_all_started(:kathikon)

defmodule Example.ScheduledWorker do
  use Kathikon.Worker

  @impl true
  def perform(%Kathikon.Job{args: args}) do
    IO.inspect(args, label: "scheduled job ran")
    :ok
  end
end

at = DateTime.add(DateTime.utc_now(), 3, :second)

{:ok, at_id} = Kathikon.schedule(Example.ScheduledWorker, %{"source" => "at"}, at: at)
IO.puts("scheduled #{at_id} for #{DateTime.to_iso8601(at)}")

{:ok, in_id} = Kathikon.schedule(Example.ScheduledWorker, %{"source" => "in"}, in: 2)
IO.puts("scheduled #{in_id} to run in 2 seconds")

# The promoter checks every second, so a job can start up to a second late.
Process.sleep(6_000)

for id <- [at_id, in_id] do
  {:ok, job} = Kathikon.fetch(id)
  IO.puts("#{id}: #{job.state}")
end
