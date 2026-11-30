defmodule Kathikon.Queue do
  @moduledoc """
  Supervisor that owns one `Kathikon.Dispatcher` per queue.

  The module is a `DynamicSupervisor` registered as `Kathikon.Queue`. The
  Kathikon runtime starts it and then calls `start_configured/0`, again after every restart of this supervisor. After that
  `Kathikon.insert/3`, `Kathikon.schedule/3` and the scheduler call
  `ensure_started/1` with the target queue of every job, so a queue that is
  not in the configuration gets a dispatcher the first time a job is inserted
  into it.

  ## Configuration

  All keys are read from `config :kathikon`:

    * `queues` - keyword list of queue name to queue options. Default
      `[default: [concurrency: 10]]`. `start_configured/0` starts one
      dispatcher for each name listed.
    * Per queue `:concurrency` - the most jobs the queue runs at once on this
      node. Default `10`. A queue that is not listed also gets `10`.
    * `dispatch` - whether this node runs dispatchers. Default `true`. With
      `false`, `ensure_started/1` and `start_configured/0` start nothing, so
      this node inserts jobs but never claims or runs them. The promoter, the
      cron tick and the pruner still run. Use it for scripts, one-off tasks and
      web-only nodes that share a storage backend with worker nodes, for
      example `Kathikon.Storage.Ecto`. With Mnesia, which is local to the node,
      no other node sees the jobs.
    * `poll_interval` - milliseconds between polls of a dispatcher. Default
      `200`. See `Kathikon.Dispatcher`.

  Dispatchers are started with the queue name and the queue options. A
  dispatcher that crashes is restarted by this supervisor.

  ## Examples

      iex> Kathikon.Queue.ensure_started(:default)
      :ok
      iex> match?([{_pid, _}], Registry.lookup(Kathikon.Registry, {:dispatcher, :default}))
      true

  See `docs/guides/queues-and-concurrency.md`.
  """

  use DynamicSupervisor

  alias Kathikon.{Config, Dispatcher}

  @name __MODULE__

  @doc false
  def start_link(opts) do
    DynamicSupervisor.start_link(__MODULE__, opts, name: @name)
  end

  @impl true
  def init(_opts) do
    DynamicSupervisor.init(strategy: :one_for_one)
  end

  @doc """
  Starts the dispatcher of a queue unless one is already running.

  Does nothing and returns `:ok` when `config :kathikon, dispatch: false`. The
  setting is read on every call. The dispatcher gets the queue options from
  `config :kathikon, queues: [...]`, or `[concurrency: 10]` for a queue that is
  not listed.

  ## Arguments

    * `queue` - the queue name, an atom.

  ## Returns

    * `:ok` when the dispatcher was started, was already running, or
      `dispatch: false` is set.
    * `{:error, reason}` when the supervisor cannot start the dispatcher, for
      example when the `Kathikon.Queue` process is not running.

  ## Raises

  `FunctionClauseError` when `queue` is not an atom.

  ## Examples

      iex> Kathikon.Queue.ensure_started(:priority)
      :ok
      iex> match?([{_pid, _}], Registry.lookup(Kathikon.Registry, {:dispatcher, :priority}))
      true

  A second call leaves the running dispatcher alone:

      iex> Kathikon.Queue.ensure_started(:priority)
      :ok
      iex> Kathikon.Queue.ensure_started(:priority)
      :ok

  With `dispatch: false` no dispatcher starts:

      iex> Application.put_env(:kathikon, :dispatch, false)
      iex> Kathikon.Queue.ensure_started(:priority)
      :ok
      iex> Registry.lookup(Kathikon.Registry, {:dispatcher, :priority})
      []
      iex> Application.delete_env(:kathikon, :dispatch)
  """
  @spec ensure_started(atom()) :: :ok | {:error, term()}
  def ensure_started(queue) when is_atom(queue) do
    if Config.dispatch?() do
      start_dispatcher(queue)
    else
      :ok
    end
  end

  defp start_dispatcher(queue) do
    config = Config.queue_config(queue)

    case DynamicSupervisor.start_child(@name, {Dispatcher, queue: queue, config: config}) do
      {:ok, _pid} -> :ok
      {:error, {:already_started, _pid}} -> :ok
      {:error, {:already_present, _pid}} -> :ok
      other -> other
    end
  end

  @doc """
  Starts a dispatcher for every queue in `config :kathikon, queues: [...]`.

  The Kathikon runtime calls this at boot and after every restart of
  `Kathikon.Queue`, so a restart does not leave the node without dispatchers.
  It starts nothing when
  `config :kathikon, dispatch: false`. Running dispatchers are left alone, so
  calling it again is safe.

  ## Returns

  Always `:ok`. A queue whose dispatcher fails to start is skipped without an
  error.

  ## Examples

      iex> Kathikon.Queue.start_configured()
      :ok
      iex> Enum.all?(Kathikon.Config.queue_names(), fn queue ->
      ...>   match?([{_pid, _}], Registry.lookup(Kathikon.Registry, {:dispatcher, queue}))
      ...> end)
      true
  """
  @spec start_configured() :: :ok
  def start_configured do
    Enum.each(Config.queue_names(), &ensure_started/1)
    :ok
  end
end
