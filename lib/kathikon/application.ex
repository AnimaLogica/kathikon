defmodule Kathikon.Application do
  @moduledoc """
  The `:kathikon` OTP application callback.

  At boot it starts the Kathikon supervision tree: it sets up
  the storage backend (for Mnesia, the schema and tables), then starts the
  registry, the queue supervisor, the queue pause state, the scheduler promoter,
  the pruner and the cron tick (unless `config :kathikon, cron_tick: false`), and
  finally a dispatcher for every queue in `config :kathikon, queues: [...]`.

  With `config :kathikon, autostart: false` the application starts an empty
  supervisor and nothing else. Add `Kathikon` (see `Kathikon.child_spec/1`) to your
  own supervision tree instead, after the processes your storage backend needs,
  such as an Ecto repo.
  """

  use Application

  @impl true
  def start(_type, _args) do
    if Kathikon.Config.autostart?() do
      Kathikon.Runtime.start_link()
    else
      Supervisor.start_link([], strategy: :one_for_one, name: Kathikon.Application.Supervisor)
    end
  end
end
