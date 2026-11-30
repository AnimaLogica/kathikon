# Batch: a parent job starts child jobs. When every child succeeds, the parent
# completes and a continuation job runs.
#
# Run: mix run examples/batch_fanout_fanin.exs

{:ok, _} = Application.ensure_all_started(:kathikon)

defmodule Example.ProcessResultWorker do
  use Kathikon.Worker

  @impl true
  def perform(%Kathikon.Job{args: %{"ref" => ref}}) do
    IO.puts("processing #{ref}")
    :ok
  end
end

defmodule Example.ReportWorker do
  use Kathikon.Worker

  @impl true
  def perform(%Kathikon.Job{args: args}) do
    IO.inspect(args, label: "continuation job ran")
    :ok
  end
end

# A batch needs a parent job in the :running state. A real parent is a worker
# that calls Kathikon.Batch.start/3 from perform/1. Here the script inserts a
# running parent by hand to keep the example short.
parent =
  Example.ReportWorker
  |> Kathikon.Job.build(%{}, queue: :default)
  |> Map.put(:state, :running)

{:ok, parent} = Kathikon.Storage.insert(parent)

child_specs =
  Enum.map(1..3, fn n ->
    {Example.ProcessResultWorker, %{"ref" => "ref-#{n}"}, [queue: :default]}
  end)

{:ok, batch} =
  Kathikon.Batch.start(parent.id, child_specs,
    on_complete: {Example.ReportWorker, %{"parent_id" => parent.id}}
  )

IO.puts("batch #{batch.batch_id} started with #{batch.expected_count} children")

Process.sleep(2_000)

{:ok, batch} = Kathikon.Batch.status(batch.batch_id)
IO.puts("batch status: #{batch.status}, successes: #{batch.success_count}")
