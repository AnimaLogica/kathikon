defmodule MyApp.OutcomeWorker do
  @moduledoc false
  # Same code as the example in the Kathikon.Dispatcher moduledoc.
  use Kathikon.Worker

  @impl true
  def perform(%Kathikon.Job{args: %{"outcome" => outcome}}) do
    case outcome do
      "ok" -> :ok
      "value" -> {:ok, %{rows: 3}}
      "sleep" -> {:sleep, 60}
      "bad_sleep" -> {:sleep, 0}
      "discard" -> {:discard, :not_needed}
      "retry" -> {:retry, :busy}
      "error" -> {:error, :boom}
      "raise" -> raise "boom"
      "throw" -> throw(:ball)
      "exit" -> exit(:shutdown)
    end
  end
end

defmodule MyApp.InMemoryQuantum do
  @moduledoc false
  # Stand-in for the Quantum scheduler wrapper that the Kathikon.Scheduler.Quantum
  # doctests configure as `quantum_scheduler`. Jobs live in an ETS table owned by
  # the calling process, so every test starts empty.

  @behaviour Kathikon.Scheduler.Quantum.Scheduler

  @table :kathikon_doc_quantum

  defp ensure_table! do
    case :ets.whereis(@table) do
      :undefined -> :ets.new(@table, [:named_table, :public, :set])
      _ -> :ok
    end
  end

  @impl true
  def add_job(name, opts) do
    ensure_table!()
    job = %{name: name, schedule: Keyword.get(opts, :schedule), state: :active}
    :ets.insert(@table, {name, job})
    {:ok, name}
  end

  @impl true
  def delete_job(name) do
    ensure_table!()
    :ets.delete(@table, name)
    :ok
  end

  @impl true
  def fetch_job(name) do
    ensure_table!()

    case :ets.lookup(@table, name) do
      [{_, job}] -> {:ok, job}
      [] -> {:error, :not_found}
    end
  end

  @impl true
  def update_job(name, opts) do
    with {:ok, job} <- fetch_job(name) do
      updated = %{job | schedule: Keyword.fetch!(opts, :schedule)}
      :ets.insert(@table, {name, updated})
      {:ok, updated}
    end
  end

  @impl true
  def jobs do
    ensure_table!()
    for {_, job} <- :ets.tab2list(@table), do: job
  end
end
