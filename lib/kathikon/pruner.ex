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
    * `prune_batch_size` - jobs deleted per transaction. Default `500`. Read on
      every tick.

  ## How a tick works

  On each tick the pruner deletes the jobs that are prunable at the cutoff
  `now - retention_period`. A job is prunable when its state is
  `:completed`, `:cancelled` or `:discarded` and it finished at or before
  the cutoff. Jobs in `:dead` and `:failed`, and every unfinished job, are never
  pruned. A dead job stays until you discard it with `Kathikon.discard_dead/2`,
  after which the pruner deletes it like any other discarded job.

  The pruner deletes in batches of `prune_batch_size` (default 500) with
  `Kathikon.Storage.prune/2`, oldest finished jobs first, one transaction per
  batch. It keeps going while batches come back full, for at most 5 seconds per
  tick, and leaves the rest for the next tick. On the Ecto backend a batch skips
  rows another node's pruner holds, so pruners on several nodes share the work
  without waiting for each other. A delete removes the job row together with its
  history events and its uniqueness entry, so a pruned job no longer blocks a
  duplicate. For each deleted job it emits
  `[:kathikon, :job, :prune]` with the metadata `queue`, `job_id` and `state`.
  A tick that deleted at least one job also emits `[:kathikon, :pruner, :tick]`
  with the measurement `%{pruned: count}` and empty metadata. Ticks that delete
  nothing emit no event.

  Storage is the coordination layer, not long-term history. Export telemetry
  to keep an audit trail.

  When storage cannot be reached, the tick logs a warning, emits
  `[:kathikon, :storage, :error]` and stops; jobs it did not reach are pruned
  on a later tick. The next tick waits twice as long, up to 30 seconds or
  `prune_interval`, whichever is longer, until a tick succeeds.

  ## Start options

  The runtime starts the pruner with no options. Tests can pass:

    * `:interval` - tick period in ms. Default is `prune_interval`.
    * `:storage` - module that implements the `Kathikon.Storage` callbacks.
      Default `Kathikon.Storage`, which uses the configured backend. A module
      without `prune/2` is pruned through its `prunable_jobs/1` and `delete/1`.
    * `:name` - registered name. Default `Kathikon.Pruner`. `false` or `nil`
      starts the process unnamed.

  See `docs/guides/configuration.md`.
  """

  use GenServer

  alias Kathikon.{Storage, StorageGuard, Telemetry}

  @tick :tick

  # The longest one tick keeps deleting batches, in milliseconds.
  @time_budget 5_000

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
    {:ok, %{interval: interval, storage: storage, failures: 0}}
  end

  @impl true
  def handle_info(@tick, state) do
    now = DateTime.utc_now()
    retention = Kathikon.Config.retention_period()
    cutoff = DateTime.add(now, -retention, :millisecond)

    state =
      case StorageGuard.run(:prune, fn -> prune(state.storage, cutoff) end) do
        {:error, {:storage_unavailable, _}} -> %{state | failures: state.failures + 1}
        :ok -> %{state | failures: 0}
      end

    schedule_tick(StorageGuard.next_interval(state.interval, state.failures))
    {:noreply, state}
  end

  defp prune(storage, cutoff) do
    pruned = prune_jobs(storage, cutoff)
    unique_cleared = clear_unique_index(storage, cutoff)

    if pruned > 0 or unique_cleared > 0 do
      Telemetry.event([:pruner, :tick], %{pruned: pruned, unique_cleared: unique_cleared}, %{})
    end

    :ok
  end

  # Deletes batches of `prune_batch_size` until one comes back short or the tick
  # has used its time budget; what is left goes on the next tick.
  defp prune_jobs(storage, cutoff) do
    limit = Kathikon.Config.prune_batch_size()
    deadline = System.monotonic_time(:millisecond) + @time_budget
    prune_batches(storage, cutoff, limit, deadline, 0)
  end

  defp prune_batches(storage, cutoff, limit, deadline, total) do
    {count, pruned} = prune_batch(storage, cutoff, limit)

    Enum.each(pruned, fn job ->
      Telemetry.event([:job, :prune], %{}, %{queue: job.queue, job_id: job.id, state: job.state})
    end)

    total = total + count

    if count >= limit and System.monotonic_time(:millisecond) < deadline,
      do: prune_batches(storage, cutoff, limit, deadline, total),
      else: total
  end

  # `Kathikon.Storage` always has `prune/2`. A custom `:storage` module may not,
  # and then its `prunable_jobs/1` and `delete/1` are used.
  defp prune_batch(storage, cutoff, limit) do
    _ = Code.ensure_loaded(storage)

    if function_exported?(storage, :prune, 2),
      do: storage.prune(cutoff, limit),
      else: Storage.prune_with(storage, cutoff, limit)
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
