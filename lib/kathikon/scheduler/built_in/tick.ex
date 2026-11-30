defmodule Kathikon.Scheduler.BuiltIn.Tick do
  @moduledoc """
  Process that fires due recurring schedules of `Kathikon.Scheduler.BuiltIn`.

  One tick process runs per node, supervised by the Kathikon runtime. It does
  not start when `config :kathikon, cron_tick: false`. The Quantum adapter
  does not need it.

  ## Configuration

    * `scheduler_interval` - milliseconds between ticks. Default `1_000`. The
      promoter of scheduled jobs reads the same key.

  ## How a tick works

  On each tick the process loads every stored schedule. A schedule is due when
  all five fields of its cron expression match the current minute in the
  configured timezone and its `last_fired_at` is in an earlier minute. For each
  due schedule the tick calls `Kathikon.insert/3` with the schedule's worker,
  args, queue and options. After a successful insert it stores `last_fired_at`
  and emits `[:kathikon, :scheduler, :fired]`. A failed insert leaves the
  schedule unmarked, so the next tick in the same minute tries again.

  A tick that fired at least one schedule emits `[:kathikon, :scheduler, :cron_tick]`
  with the measurement `%{fired: count}` and empty metadata. Ticks that fire
  nothing emit no event.

  When storage cannot be reached, the tick logs a warning, emits
  `[:kathikon, :storage, :error]` and waits twice as long before the next tick,
  up to 30 seconds, until a tick succeeds.

  Keep `scheduler_interval` well below 60_000, or matching minutes are skipped.
  A minute that no tick lands in, for example during downtime, is not
  made up later.

  ## Start options

  The runtime starts the tick process with no options. Tests can pass:

    * `:interval` - tick period in ms. Default is `scheduler_interval`.
    * `:name` - registered name. Default `Kathikon.Scheduler.BuiltIn.Tick`.
      `false` or `nil` starts the process unnamed.
  """

  use GenServer

  alias Kathikon.{Config, Scheduler.BuiltIn, StorageGuard, Telemetry}

  @tick :tick

  @doc false
  def start_link(opts \\ []) do
    {name, opts} = Keyword.pop(opts, :name, __MODULE__)
    server_opts = if name in [false, nil], do: [], else: [name: name]
    GenServer.start_link(__MODULE__, opts, server_opts)
  end

  @impl true
  def init(opts) do
    interval = Keyword.get(opts, :interval, Config.scheduler_interval())
    schedule_tick(interval)
    {:ok, %{interval: interval, failures: 0}}
  end

  @impl true
  def handle_info(@tick, state) do
    now = DateTime.utc_now()

    state =
      case StorageGuard.run(:cron_tick, fn -> BuiltIn.fire_due_schedules(now) end) do
        {:error, {:storage_unavailable, _}} ->
          %{state | failures: state.failures + 1}

        fired ->
          if fired > 0 do
            Telemetry.event([:scheduler, :cron_tick], %{fired: fired}, %{})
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
