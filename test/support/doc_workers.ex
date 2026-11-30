defmodule MyApp.EmailWorker do
  @moduledoc false
  # Stand-ins for the application modules that doc examples refer to, so the
  # examples are real code that doctests can run.
  use Kathikon.Worker

  @impl true
  def perform(%Kathikon.Job{args: %{"to" => _to}}), do: :ok
  def perform(_job), do: :ok
end

defmodule MyApp.DigestWorker do
  @moduledoc false
  use Kathikon.Worker

  @impl true
  def perform(_job), do: :ok
end

defmodule MyApp.ReportWorker do
  @moduledoc false
  use Kathikon.Worker

  @impl true
  def perform(_job), do: {:ok, %{rows: 3}}
end

defmodule MyApp.ImportWorker do
  @moduledoc false
  use Kathikon.Worker

  @impl true
  def perform(_job), do: :ok
end

defmodule MyApp.ReduceWorker do
  @moduledoc false
  use Kathikon.Worker

  @impl true
  def perform(_job), do: :ok
end

defmodule MyApp.FlakyWorker do
  @moduledoc false
  use Kathikon.Worker

  @impl true
  def perform(_job), do: {:error, :timeout}
end
