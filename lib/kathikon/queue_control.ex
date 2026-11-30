defmodule Kathikon.QueueControl do
  @moduledoc """
  Process that remembers which queues are paused on this node.

  `Kathikon.pause_queue/1`, `Kathikon.resume_queue/1` and
  `Kathikon.queue_status/1` call the functions of this module, and so do the
  dashboard and the report. Application code normally uses those instead.

  A `Kathikon.Dispatcher` asks this process before every poll. While its
  queue is paused it claims no new jobs. Jobs that are already running finish
  normally, and inserting into a paused queue still works: the jobs wait in
  `:available` or `:scheduled`.

  The paused set is a `MapSet` in the memory of one process:

    * It is per node. Pausing a queue does not pause the same queue on other
      nodes, even with a shared storage backend.
    * It is not persisted. A restart of the node or of this process clears it,
      and every queue runs again.
    * Any atom can be paused, including a queue that has no dispatcher yet.

  The Kathikon runtime starts the process, registered as `Kathikon.QueueControl`.

  ## Examples

      iex> Kathikon.QueueControl.pause(:default)
      :ok
      iex> Kathikon.QueueControl.status(:default)
      %{queue: :default, paused: true}
      iex> Kathikon.QueueControl.resume(:default)
      :ok
      iex> Kathikon.QueueControl.paused?(:default)
      false
  """

  use GenServer

  @name __MODULE__

  @doc false
  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: @name)
  end

  @doc """
  Pauses a queue on this node.

  Pausing a queue that is already paused has no effect.

  ## Arguments

    * `queue` - the queue name, an atom.

  ## Returns

  Always `:ok`.

  ## Raises

  `FunctionClauseError` when `queue` is not an atom. The call exits when the
  `Kathikon.QueueControl` process is not running.

  ## Examples

      iex> Kathikon.QueueControl.pause(:default)
      :ok
      iex> Kathikon.QueueControl.paused?(:default)
      true
  """
  @spec pause(atom()) :: :ok
  def pause(queue) when is_atom(queue), do: GenServer.call(@name, {:pause, queue})

  @doc """
  Resumes a queue on this node.

  Resuming a queue that is not paused has no effect. The dispatcher claims jobs
  again at its next poll.

  ## Arguments

    * `queue` - the queue name, an atom.

  ## Returns

  Always `:ok`.

  ## Raises

  `FunctionClauseError` when `queue` is not an atom.

  ## Examples

      iex> Kathikon.QueueControl.pause(:default)
      :ok
      iex> Kathikon.QueueControl.resume(:default)
      :ok
      iex> Kathikon.QueueControl.paused?(:default)
      false
  """
  @spec resume(atom()) :: :ok
  def resume(queue) when is_atom(queue), do: GenServer.call(@name, {:resume, queue})

  @doc """
  Returns whether a queue is paused on this node.

  ## Arguments

    * `queue` - the queue name, an atom.

  ## Raises

  `FunctionClauseError` when `queue` is not an atom.

  ## Examples

      iex> Kathikon.QueueControl.resume(:integration)
      :ok
      iex> Kathikon.QueueControl.paused?(:integration)
      false
      iex> Kathikon.QueueControl.pause(:integration)
      :ok
      iex> Kathikon.QueueControl.paused?(:integration)
      true
  """
  @spec paused?(atom()) :: boolean()
  def paused?(queue) when is_atom(queue), do: GenServer.call(@name, {:paused?, queue})

  @doc """
  Returns the pause state of a queue as a map.

  ## Arguments

    * `queue` - the queue name, an atom.

  ## Returns

  A map `%{queue: queue, paused: boolean}`.

  ## Raises

  `FunctionClauseError` when `queue` is not an atom.

  ## Examples

      iex> Kathikon.QueueControl.resume(:priority)
      :ok
      iex> Kathikon.QueueControl.status(:priority)
      %{queue: :priority, paused: false}
  """
  @spec status(atom()) :: map()
  def status(queue) when is_atom(queue), do: GenServer.call(@name, {:status, queue})

  @impl true
  def init(_opts), do: {:ok, %{paused: MapSet.new()}}

  @impl true
  def handle_call({:pause, queue}, _from, state) do
    {:reply, :ok, %{state | paused: MapSet.put(state.paused, queue)}}
  end

  def handle_call({:resume, queue}, _from, state) do
    {:reply, :ok, %{state | paused: MapSet.delete(state.paused, queue)}}
  end

  def handle_call({:paused?, queue}, _from, state) do
    {:reply, MapSet.member?(state.paused, queue), state}
  end

  def handle_call({:status, queue}, _from, state) do
    paused = MapSet.member?(state.paused, queue)
    {:reply, %{queue: queue, paused: paused}, state}
  end
end
