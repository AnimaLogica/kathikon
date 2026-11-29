# Basic worker: insert a job, wait for it to finish, read its result.
#
# Run: mix run examples/basic_worker.exs

{:ok, _} = Application.ensure_all_started(:kathikon)

defmodule Example.SuccessWorker do
  use Kathikon.Worker

  @impl true
  def perform(%Kathikon.Job{args: %{"hello" => name}}) do
    {:ok, "hello, #{name}"}
  end
end

{:ok, job} = Kathikon.insert(Example.SuccessWorker, %{"hello" => "world"})
IO.puts("inserted #{job.id} in state #{job.state}")

# The dispatcher polls every 200 ms by default, so give it a moment.
Process.sleep(1_000)

{:ok, finished} = Kathikon.fetch(job.id)
IO.puts("state: #{finished.state}, attempts: #{finished.attempts}")
IO.inspect(Kathikon.result(job.id), label: "result")
