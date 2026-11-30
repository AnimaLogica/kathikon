defmodule Kathikon.Job.StateMachine do
  @moduledoc """
  The rules for moving a job from one state to another.

  Storage backends call this module before every state change, so a job can only
  move along the transitions below. A move that is not listed returns
  `{:error, {:invalid_transition, from, to}}`. The states are described in
  `Kathikon.Job`.

  ## Allowed transitions

      scheduled            -> available, cancelled
      available            -> claimed, cancelled
      claimed              -> running, cancelled
      running              -> completed, retryable, failed, waiting_for_children,
                              discarded, scheduled
      waiting_for_children -> completed, failed
      retryable            -> scheduled, available, claimed
      failed               -> dead, discarded
      completed            -> (none)
      discarded            -> (none)
      cancelled            -> (none)
      dead                 -> discarded

  `:running -> :scheduled` is a deferral (a worker returned `{:sleep, seconds}`).
  `:retryable -> :claimed` is a claim of a retryable job whose backoff has passed.

  `:completed`, `:discarded`, `:cancelled` and `:dead` are terminal: Kathikon never
  moves a job out of them on its own. The one exception is `:dead -> :discarded`,
  which an operator takes with `Kathikon.discard_dead/2` to clear a dead job.
  `:failed` is not terminal, but jobs only pass through it on the way to `:dead`.

  The legacy state name `:executing` is accepted everywhere and read as
  `:running`.

  ## Examples

      iex> Kathikon.Job.StateMachine.transition(:available, :claimed)
      :ok
      iex> Kathikon.Job.StateMachine.transition(:completed, :available)
      {:error, {:invalid_transition, :completed, :available}}
  """

  @transitions %{
    scheduled: [:available, :cancelled],
    available: [:claimed, :cancelled],
    claimed: [:running, :cancelled],
    running: [:completed, :retryable, :failed, :waiting_for_children, :discarded, :scheduled],
    waiting_for_children: [:completed, :failed],
    retryable: [:scheduled, :available, :claimed],
    failed: [:dead, :discarded],
    completed: [],
    discarded: [],
    cancelled: [],
    dead: [:discarded]
  }

  @doc """
  Returns `true` when a job may move from `from` to `to`.

  ## Arguments

    * `from` - the current state, an atom. `:executing` is read as `:running`.
    * `to` - the target state, an atom. `:executing` is read as `:running`.

  An unknown state is never allowed, so the result is `false`.

  ## Examples

      iex> Kathikon.Job.StateMachine.allowed?(:running, :completed)
      true
      iex> Kathikon.Job.StateMachine.allowed?(:available, :running)
      false
      iex> Kathikon.Job.StateMachine.allowed?(:executing, :completed)
      true
      iex> Kathikon.Job.StateMachine.allowed?(:bogus, :available)
      false
  """
  @spec allowed?(atom(), atom()) :: boolean()
  def allowed?(from, to) do
    from = normalize(from)
    to = normalize(to)
    to in Map.get(@transitions, from, [])
  end

  @doc """
  Checks a transition.

  ## Arguments

    * `from` - the current state, an atom.
    * `to` - the target state, an atom.

  ## Returns

    * `:ok` - the move is allowed.
    * `{:error, {:invalid_transition, from, to}}` - the move is not allowed.
      `from` and `to` are the normalized states (`:executing` appears as
      `:running`).

  ## Examples

      iex> Kathikon.Job.StateMachine.transition(:running, :retryable)
      :ok
      iex> Kathikon.Job.StateMachine.transition(:dead, :available)
      {:error, {:invalid_transition, :dead, :available}}
      iex> Kathikon.Job.StateMachine.transition(:executing, :scheduled)
      :ok
  """
  @spec transition(atom(), atom()) :: :ok | {:error, {:invalid_transition, atom(), atom()}}
  def transition(from, to) do
    from = normalize(from)
    to = normalize(to)

    if allowed?(from, to) do
      :ok
    else
      {:error, {:invalid_transition, from, to}}
    end
  end

  @doc """
  Returns the states a job can move to from `state`.

  ## Arguments

    * `state` - the current state, an atom. `:executing` is read as `:running`.

  Returns `[]` for a terminal state and for an unknown state.

  ## Examples

      iex> Kathikon.Job.StateMachine.reachable_from(:scheduled)
      [:available, :cancelled]
      iex> Kathikon.Job.StateMachine.reachable_from(:completed)
      []
      iex> Kathikon.Job.StateMachine.reachable_from(:dead)
      [:discarded]
  """
  @spec reachable_from(atom()) :: [atom()]
  def reachable_from(state), do: Map.get(@transitions, normalize(state), [])

  @doc """
  Returns `true` when `state` is terminal: `:completed`, `:discarded`,
  `:cancelled` or `:dead`. Kathikon never moves a job out of a terminal state on
  its own. An operator can still discard a `:dead` job.

  ## Arguments

    * `state` - a state, an atom.

  ## Examples

      iex> Kathikon.Job.StateMachine.terminal?(:completed)
      true
      iex> Kathikon.Job.StateMachine.terminal?(:retryable)
      false
      iex> Kathikon.Job.StateMachine.terminal?(:failed)
      false
  """
  @spec terminal?(atom()) :: boolean()
  def terminal?(state) do
    normalize(state) in [:completed, :discarded, :cancelled, :dead]
  end

  @doc """
  Returns the 11 states, in no particular order.

  The legacy `:executing` is not in the list.

  ## Examples

      iex> states = Kathikon.Job.StateMachine.states()
      iex> length(states)
      11
      iex> Enum.sort(states)
      [:available, :cancelled, :claimed, :completed, :dead, :discarded, :failed, :retryable, :running, :scheduled, :waiting_for_children]
  """
  @spec states() :: [atom()]
  def states, do: Map.keys(@transitions)

  @doc false
  def normalize(:executing), do: :running
  def normalize(state) when is_atom(state), do: state
end
