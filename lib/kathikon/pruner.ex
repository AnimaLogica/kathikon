defmodule Kathikon.Pruner do
  @moduledoc """
  Process that deletes finished jobs after a retention period.

  The Kathikon runtime starts one pruner per node, registered as
  `Kathikon.Pruner`.

  Each tick also clears uniqueness index rows for `:failed` and `:dead` jobs
  older than `retention_period` (see `Kathikon.Storage.clear_unique_index/1`).
  Those jobs are kept for the dead-letter queue; only their index rows go.
  Emits `[:kathikon, :pruner, :tick]` with `%{pruned: n, unique_cleared: m}`
  when either count is above zero.

  ## Configuration

  Read from `config :kathikon`:

    * `prune_interval` - milliseconds between ticks. Default `60_000`. Read
      when the process starts.
    * `retention_period` - milliseconds a finished job is kept. Default
      `604_800_000` (7 days). Read on every tick.

  ## How a tick works

  On each tick the pruner asks storage for the jobs that are prunable at the
  cutoff `now - retention_period`. A job is prunable when its state is
  `:completed`, `:cancelled` or `:discarded` and it finished at or before
  the cutoff. Jobs in `:dead` and `:failed`, and every unfinished job, are never
  pruned. A dead job stays until you discard it with `Kathikon.discard_dead/2`,
  after which the pruner deletes it like any other discarded job.

  The pruner deletes each prunable job one at a time. A delete removes the job
  row together with its history events and its uniqueness entry, so a pruned
  job no longer blocks a duplicate. For each deleted job it emits
  `[:kathikon, :job, :prune]` with the metadata `queue`, `job_id` and `state`.
  A tick that deleted at least one job also emits `[:kathikon, :pruner, :tick]`
  with the measurement `%{pruned: count}` and empty metadata. Ticks that delete
  nothing emit no event.

  Storage is the coordination layer, not long-term history. Export telemetry
  to keep an audit trail.

  ## Start options

  The runtime starts the pruner with no options. Tests can pass:

    * `:interval` - tick period in ms. Default is `prune_interval`.
    * `:storage` - module that implements the `Kathikon.Storage` callbacks.
      Default `Kathikon.Storage`, which uses the configured backend.
    * `:name` - registered name. Default `Kathikon.Pruner`. `false` or `nil`
      starts the process unnamed.

  See `docs/guides/configuration.md`.
  """

  use GenServer

  alias Kathikon.{Storage, Telemetry}

  @tick :tick

  @doc false
  def start_link(opts \\ []) do
    {name, opts} = Keyword.pop(opts, :name, __MODULE__)
    server_opts = if name in [false, nil], do: [], else: [name: name]
    GenServer.start_link(__MODULE__, opts, server_opts)
  end

  @impl true
  def init(opts) do
    interval = Keyword.get(opts, :interval, Kathikon.Config.prune_interval())
    storage = Keyword.get(opts, :storage, Storage)
    schedule_tick(interval)
    {:ok, %{interval: interval, storage: storage}}
  end

  @impl true
  def handle_info(@tick, state) do
    now = DateTime.utc_now()
    retention = Kathikon.Config.retention_period()
    cutoff = DateTime.add(now, -retention, :millisecond)
    pruned = prune_jobs(state.storage, cutoff)
    unique_cleared = clear_unique_index(state.storage, cutoff)

    if pruned > 0 or unique_cleared > 0 do
      Telemetry.event([:pruner, :tick], %{pruned: pruned, unique_cleared: unique_cleared}, %{})
    end

    schedule_tick(state.interval)
    {:noreply, state}
  end

  defp prune_jobs(storage, cutoff) do
    storage.prunable_jobs(cutoff)
    |> Enum.reduce(0, fn job, count ->
      storage.delete(job.id)

      Telemetry.event([:job, :prune], %{}, %{
        queue: job.queue,
        job_id: job.id,
        state: job.state
      })

      count + 1
    end)
  end

  # `Kathikon.Storage` checks the backend itself; a custom `:storage` module
  # without the optional callback clears nothing.
  defp clear_unique_index(storage, cutoff) do
    _ = Code.ensure_loaded(storage)

    if function_exported?(storage, :clear_unique_index, 1),
      do: storage.clear_unique_index(cutoff),
      else: 0
  end

  defp schedule_tick(interval) do
    Process.send_after(self(), @tick, interval)
  end
end
