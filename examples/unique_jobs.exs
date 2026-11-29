# Unique jobs: coalesce duplicate enqueues
# Run: mix run examples/unique_jobs.exs

{:ok, _} = Application.ensure_all_started(:kathikon)
Logger.configure(level: :warning)

defmodule Example.MediaWorker do
  # Two inserts with the same media_id within 60 seconds are one job.
  use Kathikon.Worker,
    unique: [period: 60, criteria: fn job -> job.args["media_id"] end]

  def perform(%{args: %{"media_id" => id}}) do
    IO.puts("processed media #{id}")
    :ok
  end
end

# Pause the queue so the duplicate insert sees the first job before it runs.
:ok = Kathikon.pause_queue(:default)

{:ok, first} = Kathikon.insert(Example.MediaWorker, %{"media_id" => 7, "source" => "upload"})
{:ok, second} = Kathikon.insert(Example.MediaWorker, %{"media_id" => 7, "source" => "retry"})
IO.inspect(second.id == first.id, label: "same media_id coalesced")

# Insert-level options merge over the worker's: same criteria and period,
# but a conflict returns an error instead of the existing job.
conflict = Kathikon.insert(Example.MediaWorker, %{"media_id" => 7}, unique: [on_conflict: :error])
IO.inspect(conflict, label: "on_conflict: :error")

# unique: false skips the check.
{:ok, forced} = Kathikon.insert(Example.MediaWorker, %{"media_id" => 7}, unique: false)
IO.inspect(forced.id != first.id, label: "unique: false inserted a new job")

# insert_many applies the same rules per spec and counts the coalesced ones.
{:ok, summary} =
  Kathikon.insert_many([
    {Example.MediaWorker, %{"media_id" => 8}},
    {Example.MediaWorker, %{"media_id" => 8}},
    {Example.MediaWorker, %{"media_id" => 9}}
  ])

IO.inspect(Map.take(summary, [:inserted, :coalesced, :errors]), label: "insert_many")

:ok = Kathikon.resume_queue(:default)

# A completed job keeps blocking for the rest of the period. The insert returns
# it, and Kathikon logs a warning because no new work will run.
wait_completed = fn id ->
  Enum.find_value(1..100, fn _ ->
    Process.sleep(50)
    match?({:ok, %{state: :completed}}, Kathikon.fetch(id))
  end)
end

true = wait_completed.(first.id)
{:ok, again} = Kathikon.insert(Example.MediaWorker, %{"media_id" => 7})
IO.inspect({again.id == first.id, again.state}, label: "insert after completion")
