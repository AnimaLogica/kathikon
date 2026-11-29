# Reporting: summaries of the stored jobs.
#
# Run: mix run examples/reporting.exs

{:ok, _} = Application.ensure_all_started(:kathikon)

defmodule Example.Worker do
  use Kathikon.Worker

  @impl true
  def perform(_job), do: :ok
end

{:ok, _} = Kathikon.insert(Example.Worker, %{})
Process.sleep(1_000)

IO.inspect(Kathikon.Report.queue_summary(), label: "queues")
IO.inspect(Kathikon.Report.job_counts(), label: "counts")
IO.inspect(Kathikon.Report.dead_letter_summary(), label: "dead letter")
