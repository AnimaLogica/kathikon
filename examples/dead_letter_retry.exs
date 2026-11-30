# Dead jobs: a job that fails every attempt becomes :dead. retry_dead/2
# inserts a new job with the same worker and args.
#
# Run: mix run examples/dead_letter_retry.exs

{:ok, _} = Application.ensure_all_started(:kathikon)

defmodule Example.FailWorker do
  use Kathikon.Worker

  @impl true
  def perform(_job), do: {:error, :always_fails}
end

{:ok, job} = Kathikon.insert(Example.FailWorker, %{}, max_attempts: 1)
Process.sleep(1_000)

case Kathikon.fetch(job.id) do
  {:ok, %{state: :dead} = dead} ->
    IO.puts("job #{dead.id} is dead after #{dead.attempts} attempt(s)")
    IO.inspect(Kathikon.errors(job.id), label: "errors")

    # The dead job stays :dead. The rerun is a new job.
    {:ok, rerun} = Kathikon.retry_dead(job.id)
    IO.puts("rerun inserted as #{rerun.id}, rerun_of: #{rerun.rerun_of}")

  other ->
    IO.inspect(other, label: "unexpected result")
end
