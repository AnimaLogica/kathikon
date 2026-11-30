defmodule Kathikon.Scheduler.Promoter do
  @moduledoc """
  Process that promotes scheduled jobs to `:available` when their time arrives.

  One promoter runs per node, supervised by the Kathikon runtime. It serves
  one-time jobs from `Kathikon.insert/3` (`:schedule_at`, `:schedule_in`),
  `Kathikon.schedule/3`, retries deferred with `{:sleep, seconds}`, and retries
  scheduled with `Kathikon.retry/2`.

  ## Configuration

    * `scheduler_interval` - milliseconds between ticks. Default `1_000`. The
      tick process of the built-in cron scheduler reads the same key.

  ## How a tick works

  On each tick the promoter calls the storage backend with the current UTC
  time. The backend moves every `:scheduled` job whose `scheduled_at` is not
  later than that time to `:available`, sets its `available_at` to that time,
  and writes a history event. It does this for all due jobs in one transaction,
  so jobs due together become claimable together. The queue dispatcher then
  claims them in its next poll.

  A tick that promoted at least one job emits `[:kathikon, :scheduler, :tick]`
  with the measurement `%{promoted: count}` and empty metadata. Ticks that
  promote nothing emit no event.

  Scheduling latency is up to `scheduler_interval` plus the dispatcher poll
  interval.

  When storage cannot be reached, the tick logs a warning, emits
  `[:kathikon, :storage, :error]` and waits twice as long before the next tick,
  up to 30 seconds, until a tick succeeds.

  ## Start options

  The runtime starts the promoter with no options. Tests and embedded setups
  can pass:

    * `:interval` - tick period in ms. Default is `scheduler_interval`.
    * `:storage` - module that implements the `Kathikon.Storage` callbacks.
      Default `Kathikon.Storage`, which uses the configured backend.
    * `:name` - registered name. Default `Kathikon.Scheduler.Promoter`. `false`
      or `nil` starts the process unnamed.
  """

  use GenServer

  alias Kathikon.{Storage, StorageGuard, Telemetry}

  @tick :tick

  @doc false
  def start_link(opts \\ []) do
    {name, opts} = Keyword.pop(opts, :name, __MODULE__)
    server_opts = if name in [false, nil], do: [], else: [name: name]
    GenServer.start_link(__MODULE__, opts, server_opts)
  end

  @impl true
  def init(opts) do
    interval = Keyword.get(opts, :interval, Kathikon.Config.scheduler_interval())
    storage = Keyword.get(opts, :storage, Storage)
    schedule_tick(interval)
    {:ok, %{interval: interval, storage: storage, failures: 0}}
  end

  @impl true
  def handle_info(@tick, state) do
    now = DateTime.utc_now()

    state =
      case StorageGuard.run(:promote, fn -> state.storage.promote_scheduled(now) end) do
        {:error, {:storage_unavailable, _}} ->
          %{state | failures: state.failures + 1}

        promoted ->
          if promoted > 0 do
            Telemetry.event([:scheduler, :tick], %{promoted: promoted}, %{})
          end

          %{state | failures: 0}
      end

    schedule_tick(StorageGuard.next_interval(state.interval, state.failures))
    {:noreply, state}
  end

  defp schedule_tick(interval) do
    Process.send_after(self(), @tick, interval)
  end
end
