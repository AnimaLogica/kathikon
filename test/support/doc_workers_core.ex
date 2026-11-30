defmodule MyApp.Mailer do
  @moduledoc false
  # Stand-in for the mail client that the sample workers call.
  def deliver("down@example.com"), do: {:error, :smtp_down}
  def deliver("bad-address"), do: {:error, :invalid_address}
  def deliver(_to), do: :ok
end

defmodule MyApp.Reports do
  @moduledoc false
  def count_rows(_report_id), do: 3
end

defmodule MyApp.RateLimiter do
  @moduledoc false
  def allow?(0), do: false
  def allow?(_user_id), do: true
end

defmodule MyApp.Http do
  @moduledoc false
  def post("https://ok.example"), do: {:ok, 200}
  def post("https://gone.example"), do: {:ok, 410}
  def post("https://busy.example"), do: {:ok, 503}
  def post("https://down.example"), do: {:error, :econnrefused}
end

defmodule MyApp.WelcomeEmailWorker do
  @moduledoc false
  use Kathikon.Worker

  @impl true
  def perform(%Kathikon.Job{args: %{"to" => to}}) do
    case MyApp.Mailer.deliver(to) do
      :ok -> :ok
      {:error, :invalid_address} -> {:discard, :invalid_address}
      {:error, reason} -> {:error, reason}
    end
  end
end

defmodule MyApp.ReportExportWorker do
  @moduledoc false
  use Kathikon.Worker

  @impl true
  def perform(%Kathikon.Job{args: %{"report_id" => report_id}}) do
    {:ok, %{"rows" => MyApp.Reports.count_rows(report_id)}}
  end
end

defmodule MyApp.RateLimitedWorker do
  @moduledoc false
  use Kathikon.Worker

  @impl true
  def perform(%Kathikon.Job{args: %{"user_id" => user_id}}) do
    if MyApp.RateLimiter.allow?(user_id), do: :ok, else: {:sleep, 30}
  end
end

defmodule MyApp.WebhookWorker do
  @moduledoc false
  use Kathikon.Worker

  @impl true
  def perform(%Kathikon.Job{args: %{"url" => url}}) do
    case MyApp.Http.post(url) do
      {:ok, status} when status in 200..299 -> :ok
      {:ok, status} when status in 400..499 -> {:discard, {:http_status, status}}
      {:ok, status} -> {:retry, {:http_status, status}}
      {:error, reason} -> {:error, reason}
    end
  end
end

defmodule MyApp.ThumbnailWorker do
  @moduledoc false
  use Kathikon.Worker,
    unique: [period: 60, criteria: fn %Kathikon.Job{args: args} -> args["media_id"] end]

  @impl true
  def perform(%Kathikon.Job{args: %{"media_id" => _media_id}}), do: :ok
end

defmodule MyApp.QueueRunner do
  @moduledoc false
  # Lets a paused doctest queue run its jobs: resumes the queue, waits until no
  # job on it is available, claimed or running, then pauses it again.

  @waiting [:available, :claimed, :running]

  @spec drain(atom(), pos_integer()) :: :ok
  def drain(queue, timeout \\ 5_000) do
    :ok = Kathikon.resume_queue(queue)
    :ok = Kathikon.start_queue(queue)
    deadline = System.monotonic_time(:millisecond) + timeout

    try do
      wait(queue, deadline)
    after
      Kathikon.pause_queue(queue)
    end
  end

  defp wait(queue, deadline) do
    pending = Enum.count(Kathikon.all(), &(&1.queue == queue and &1.state in @waiting))

    cond do
      pending == 0 ->
        :ok

      System.monotonic_time(:millisecond) > deadline ->
        raise "queue #{inspect(queue)} did not drain in time: " <>
                inspect(%{
                  status: Kathikon.queue_status(queue),
                  dispatcher: Registry.lookup(Kathikon.Registry, {:dispatcher, queue}),
                  jobs: for(j <- Kathikon.all(), do: {j.queue, j.state, j.worker})
                })

      true ->
        Process.sleep(10)
        wait(queue, deadline)
    end
  end
end

defmodule MyApp.TelemetryForwarder do
  @moduledoc false
  # Telemetry handler that sends each event to the pid given as handler config.

  def handle_event(event, measurements, metadata, pid) do
    send(pid, {:telemetry, event, measurements, metadata})
    :ok
  end
end

defmodule MyApp.AvatarWorker do
  @moduledoc false
  use Kathikon.Worker, unique: [period: 300, criteria: &__MODULE__.unique_key/1]

  def unique_key(%Kathikon.Job{args: %{"user_id" => user_id}}), do: user_id

  @impl true
  def perform(%Kathikon.Job{args: %{"user_id" => _user_id}}), do: :ok
end

defmodule MyApp.AvatarSyncWorker do
  @moduledoc false
  use Kathikon.Worker, unique: [period: 300, criteria: {MyApp.AvatarWorker, :unique_key}]

  @impl true
  def perform(%Kathikon.Job{args: %{"user_id" => _user_id}}), do: :ok
end

defmodule MyApp.FileImportWorker do
  @moduledoc false
  use Kathikon.Worker

  @impl true
  def perform(%Kathikon.Job{args: %{"file" => file}}) do
    case File.read(file) do
      {:ok, data} -> {:ok, %{"bytes" => byte_size(data)}}
      {:error, :enoent} -> {:discard, :file_missing}
      {:error, reason} -> {:error, reason}
    end
  end
end
