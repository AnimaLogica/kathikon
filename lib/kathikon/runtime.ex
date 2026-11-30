defmodule Kathikon.Runtime do
  @moduledoc false

  # The Kathikon supervision tree. `Kathikon.Application` starts it at boot, or a
  # host app starts it with `Kathikon` (see `Kathikon.child_spec/1`) after the
  # processes its storage backend needs (an Ecto repo, for example).
  #
  # `start_link/1` sets up storage, then starts a one-for-one supervisor named
  # `Kathikon.Supervisor` with the registry, the queue pause state, the queue
  # supervisor (which starts a dispatcher for every configured queue, again
  # after each of its restarts), the scheduler promoter, the pruner and (unless
  # `config :kathikon, cron_tick: false`) the cron tick. `opts` is ignored.
  #
  # Storage setup runs once, synchronously. An error that retrying cannot fix,
  # such as missing tables, a database version below the minimum or a repo that
  # is not started, raises from `start_link/1` as before. When the database
  # cannot be reached (see `Kathikon.StorageGuard`), the tree starts anyway, so
  # the host's supervisor does not fail along with the database: the periodic
  # processes back off until storage answers, and `Kathikon.Runtime.SetupRetry`
  # runs the setup again until it succeeds. If a retry then finds an error that
  # retrying cannot fix, it stops the tree.

  require Logger

  alias Kathikon.StorageGuard

  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(_opts \\ []) do
    setup = &Kathikon.Storage.setup/0

    retry_children =
      case try_setup(setup) do
        :ok ->
          []

        {:retry, error} ->
          Logger.warning(
            "[kathikon] storage is unreachable at boot (#{Exception.message(error)}). " <>
              "Starting anyway and retrying the setup in the background."
          )

          [{Kathikon.Runtime.SetupRetry, setup: setup, supervisor: Kathikon.Supervisor}]

        {:fatal, error, stacktrace} ->
          reraise error, stacktrace
      end

    children =
      [
        {Registry, keys: :unique, name: Kathikon.Registry},
        Kathikon.QueueControl,
        Kathikon.Storage.Undecodable,
        Kathikon.Queue.Supervisor,
        Kathikon.Scheduler.Promoter,
        Kathikon.Pruner
      ] ++ cron_tick_children() ++ retry_children

    Supervisor.start_link(children, strategy: :one_for_one, name: Kathikon.Supervisor)
  end

  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    %{
      id: Kathikon,
      start: {__MODULE__, :start_link, [opts]},
      type: :supervisor
    }
  end

  @doc false
  # Runs a storage setup function and sorts the outcome: `:ok`, `{:retry, error}`
  # when the error is one a retry can fix, or `{:fatal, error, stacktrace}`.
  @spec try_setup((-> :ok)) ::
          :ok | {:retry, Exception.t()} | {:fatal, Exception.t(), Exception.stacktrace()}
  def try_setup(setup) do
    :ok = setup.()
  rescue
    error ->
      if StorageGuard.retryable_error?(error),
        do: {:retry, error},
        else: {:fatal, error, __STACKTRACE__}
  end

  defp cron_tick_children do
    if Application.get_env(:kathikon, :cron_tick, true) do
      [Kathikon.Scheduler.BuiltIn.Tick]
    else
      []
    end
  end
end
