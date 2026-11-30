defmodule Kathikon.Queue.Starter do
  @moduledoc false

  # Starts a dispatcher for every configured queue when it starts, then idles.
  # See `Kathikon.Queue.Supervisor`.

  use GenServer

  @doc false
  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @impl true
  def init(_opts) do
    # Dispatchers do not touch storage when they start, so this cannot fail on
    # an unreachable database.
    :ok = Kathikon.Queue.start_configured()
    {:ok, nil, :hibernate}
  end
end
