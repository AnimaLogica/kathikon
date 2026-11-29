# Compare Kathikon.insert/3 with Kathikon.insert_many/2.
# Run: mix run examples/benchmark_bulk_enqueue.exs
#      mix run examples/benchmark_bulk_enqueue.exs -- 1000 5000
#      mix run examples/benchmark_bulk_enqueue.exs -- disc
#      mix run examples/benchmark_bulk_enqueue.exs -- disc 1000 5000
#      mix run examples/benchmark_bulk_enqueue.exs -- many-only 200000
#
# `many-only` skips insert/3, which takes minutes at 200,000 jobs. A large
# count checks that insert_many/2 time grows linearly with the batch size.

args = Enum.reject(System.argv(), &(&1 == "--"))
copies = if "disc" in args, do: :disc, else: :ram
many_only? = "many-only" in args

# mix run starts the application before this script. Stop it so the copy
# type and, for disc, the schema directory are in place before setup.
if copies == :disc do
  dir = Path.join(System.tmp_dir!(), "kathikon-bench-#{System.unique_integer([:positive])}")
  File.mkdir_p!(dir)
  Application.put_env(:mnesia, :dir, String.to_charlist(dir))
end

Application.put_env(:kathikon, :mnesia_copies, copies)
_ = Application.stop(:kathikon)
_ = Application.stop(:mnesia)
{:ok, _} = Application.ensure_all_started(:kathikon)

actual =
  case copies do
    :disc -> :mnesia.table_info(:kathikon_jobs, :disc_copies)
    :ram -> :mnesia.table_info(:kathikon_jobs, :ram_copies)
  end

if node() not in actual do
  raise "expected :kathikon_jobs #{copies} copies on #{node()}, table info was #{inspect(actual)}"
end
Logger.configure(level: :error)
:ok = Kathikon.pause_queue(:default)

defmodule Example.BenchWorker do
  use Kathikon.Worker

  def perform(_job), do: :ok
end

counts =
  args
  |> Enum.filter(&String.match?(&1, ~r/^\d+$/))
  |> Enum.map(&String.to_integer/1)
  |> case do
    [] -> [1_000, 5_000]
    counts -> counts
  end

chunk_size = 500

warmup = fn ->
  Enum.each(1..20, fn n ->
    {:ok, _} = Kathikon.insert(Example.BenchWorker, %{"n" => n}, queue: :default)
  end)

  {:ok, %{inserted: 20}} =
    Kathikon.insert_many(
      Enum.map(1..20, &{Example.BenchWorker, %{"n" => &1}, [queue: :default]}),
      chunk_size: chunk_size
    )

  :ok = Kathikon.Storage.clear_jobs!()
end

time_insert = fn count ->
  :ok = Kathikon.Storage.clear_jobs!()

  {microseconds, :ok} =
    :timer.tc(fn ->
      Enum.each(1..count, fn n ->
        {:ok, _} = Kathikon.insert(Example.BenchWorker, %{"n" => n}, queue: :default)
      end)
    end)

  microseconds
end

time_many = fn count, opts ->
  :ok = Kathikon.Storage.clear_jobs!()

  specs = Enum.map(1..count, &{Example.BenchWorker, %{"n" => &1}, [queue: :default]})

  {microseconds, {:ok, %{inserted: ^count, errors: []}}} =
    :timer.tc(fn ->
      Kathikon.insert_many(specs, Keyword.merge([chunk_size: chunk_size], opts))
    end)

  microseconds
end

warmup.()

IO.puts("""
Bulk enqueue benchmark
queue :default paused, chunk_size #{chunk_size}, mnesia #{copies} copies
insert/3 writes one :inserted history row; insert_many/2 does not unless history: true
""")

cell = fn microseconds, count ->
  rate = round(count / (microseconds / 1_000_000))
  ms = :io_lib.format("~8.1f ms", [microseconds / 1_000]) |> IO.iodata_to_binary()
  "#{ms} #{String.pad_leading(Integer.to_string(rate), 6)}/s"
end

columns =
  if many_only?,
    do: ["jobs", "insert_many", "history: true"],
    else: ["jobs", "insert/3", "insert_many", "history: true", "speedup"]

IO.puts(Enum.map_join(columns, "  ", &String.pad_leading(&1, 20)))

Enum.each(counts, fn count ->
  many = time_many.(count, [])
  with_history = time_many.(count, history: true)

  cells =
    if many_only? do
      [cell.(many, count), cell.(with_history, count)]
    else
      single = time_insert.(count)
      speedup = :io_lib.format("~8.1fx", [single / many]) |> IO.iodata_to_binary()
      [cell.(single, count), cell.(many, count), cell.(with_history, count), speedup]
    end

  IO.puts(Enum.map_join([Integer.to_string(count) | cells], "  ", &String.pad_leading(&1, 20)))
end)

:ok = Kathikon.Storage.clear_jobs!()
:ok = Kathikon.resume_queue(:default)
