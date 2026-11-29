# Bulk enqueue: insert independent jobs in chunks with insert_many/2.
#
# Run: mix run examples/bulk_enqueue.exs

{:ok, _} = Application.ensure_all_started(:kathikon)

defmodule Example.BulkWorker do
  use Kathikon.Worker

  @impl true
  def perform(%Kathikon.Job{args: %{"n" => n}}) do
    IO.puts("job #{n}")
    :ok
  end
end

specs = Enum.map(1..5, fn n -> {Example.BulkWorker, %{"n" => n}, [queue: :default]} end)

{:ok, %{inserted: inserted, errors: errors, ids: ids}} =
  Kathikon.insert_many(specs, chunk_size: 2)

IO.inspect({inserted, errors}, label: "bulk enqueue")

# Wait for every job to finish so the worker output prints before the script exits.
deadline = System.monotonic_time(:millisecond) + 5_000

Stream.repeatedly(fn ->
  Process.sleep(50)
  Enum.all?(ids, &match?({:ok, %{state: :completed}}, Kathikon.fetch(&1)))
end)
|> Enum.find(fn done -> done or System.monotonic_time(:millisecond) > deadline end)

IO.inspect(Enum.map(ids, &elem(Kathikon.fetch(&1), 1).state), label: "states")
