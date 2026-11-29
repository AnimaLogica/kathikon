defmodule Kathikon.Runtime do
  @moduledoc false

  # The Kathikon supervision tree. `Kathikon.Application` starts it at boot, or a
  # host app starts it with `Kathikon` (see `Kathikon.child_spec/1`) after the
  # processes its storage backend needs (an Ecto repo, for example).
  #
  # `start_link/1` sets up storage, starts a one-for-one supervisor named
  # `Kathikon.Supervisor` with the registry, the queue supervisor, the queue
  # pause state, the scheduler promoter, the pruner and (unless
  # `config :kathikon, cron_tick: false`) the cron tick, then starts a dispatcher
  # for every configured queue. `opts` is ignored.

  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(_opts \\ []) do
    :ok = Kathikon.Storage.setup()

    children =
      [
        {Registry, keys: :unique, name: Kathikon.Registry},
        Kathikon.Queue,
        Kathikon.QueueControl,
        Kathikon.Scheduler.Promoter,
        Kathikon.Pruner
      ] ++ cron_tick_children()

    with {:ok, supervisor} <-
           Supervisor.start_link(children, strategy: :one_for_one, name: Kathikon.Supervisor) do
      Kathikon.Queue.start_configured()
      {:ok, supervisor}
    end
  end

  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    %{
      id: Kathikon,
      start: {__MODULE__, :start_link, [opts]},
      type: :supervisor
    }
  end

  defp cron_tick_children do
    if Application.get_env(:kathikon, :cron_tick, true) do
      [Kathikon.Scheduler.BuiltIn.Tick]
    else
      []
    end
  end
end
