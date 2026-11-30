defmodule Kathikon.Queue.Supervisor do
  @moduledoc false

  # Keeps the configured dispatchers running across restarts of
  # `Kathikon.Queue`.
  #
  # `Kathikon.Queue` is a `DynamicSupervisor`, so when it restarts it comes back
  # with no dispatchers. This supervisor starts it followed by
  # `Kathikon.Queue.Starter` under `:rest_for_one`: every restart of
  # `Kathikon.Queue` also restarts the starter, which starts a dispatcher for
  # every configured queue again.
  #
  # It sits in `Kathikon.Supervisor` as one child. `Kathikon.Supervisor` stays
  # `:one_for_one`, because `Kathikon.QueueControl` keeps the paused queues in
  # its process state and must not restart along with the queues.

  use Supervisor

  @doc false
  def start_link(opts \\ []) do
    Supervisor.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @impl true
  def init(_opts) do
    Supervisor.init([Kathikon.Queue, Kathikon.Queue.Starter], strategy: :rest_for_one)
  end
end
