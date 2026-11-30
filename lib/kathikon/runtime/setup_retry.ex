defmodule Kathikon.Runtime.SetupRetry do
  @moduledoc false

  # Runs the storage setup again until it succeeds, after `Kathikon.Runtime`
  # started the tree while the database was unreachable.
  #
  # The first retry comes after `:interval` milliseconds (default 1_000), and
  # the wait doubles after each failure up to 30 seconds. When the setup
  # succeeds, the process logs it and exits normally; it is a temporary child,
  # so it is not restarted. When a retry finds an error that retrying cannot fix
  # (missing tables, a version below the minimum), it logs the error at
  # `:error` and stops `:supervisor` with `{:shutdown, {:storage_setup_failed,
  # error}}`, so the host's supervisor sees the failure, as it would have at
  # boot.
  #
  # Options: `:setup` (a zero-arity function, required), `:supervisor` (the
  # supervisor to stop, required) and `:interval`.

  use GenServer, restart: :temporary

  require Logger

  alias Kathikon.{Runtime, StorageGuard}

  @default_interval 1_000

  @doc false
  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts)
  end

  @impl true
  def init(opts) do
    state = %{
      setup: Keyword.fetch!(opts, :setup),
      supervisor: Keyword.fetch!(opts, :supervisor),
      interval: Keyword.get(opts, :interval, @default_interval),
      failures: 0
    }

    schedule(state)
    {:ok, state}
  end

  @impl true
  def handle_info(:retry, state) do
    case Runtime.try_setup(state.setup) do
      :ok ->
        Logger.info("[kathikon] storage setup succeeded after #{state.failures + 1} retries.")
        {:stop, :normal, state}

      {:retry, _error} ->
        state = %{state | failures: state.failures + 1}
        schedule(state)
        {:noreply, state}

      {:fatal, error, _stacktrace} ->
        Logger.error(
          "[kathikon] storage setup failed: #{Exception.message(error)}. Stopping Kathikon."
        )

        stop_supervisor(state.supervisor, error)
        {:stop, :normal, state}
    end
  end

  # The supervisor waits for its children, this process included, when it
  # stops, so the stop must come from another process.
  defp stop_supervisor(supervisor, error) do
    spawn(fn -> Supervisor.stop(supervisor, {:shutdown, {:storage_setup_failed, error}}) end)
  end

  defp schedule(state) do
    delay = StorageGuard.next_interval(state.interval, state.failures)
    Process.send_after(self(), :retry, delay)
  end
end
