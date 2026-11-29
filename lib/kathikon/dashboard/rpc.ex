defmodule Kathikon.Dashboard.RPC do
  @moduledoc """
  Calls `Kathikon.Dashboard` functions on another node over Erlang distribution.

  Use it from a tool that runs on a different node than the Kathikon
  application, such as `mix kathikon.ops --node`. Both nodes must be named,
  reachable and use the same cookie. The target node must run Kathikon.

  `call/4` is a thin wrapper over `:rpc.call/5`. It only invokes functions that
  `allowed?/1` accepts, which are the public functions of `Kathikon.Dashboard`.
  Any other name returns `{:error, {:rpc_not_allowed, fun}}` without a network
  call, so a UI cannot use it to run arbitrary functions.

  The result of a successful call is the value the `Kathikon.Dashboard`
  function returned, not wrapped. Transport failures are returned as
  `{:error, reason}` tuples. A Dashboard function can also return
  `{:error, reason}` itself, so inspect `reason` to tell them apart:
  `:nodedown`, `{:badrpc, reason}` and `{:rpc_not_allowed, fun}` come from this
  module.

  ## Examples

  Calling the local node needs no second node. The call below runs
  `Kathikon.Dashboard.queue_status/1` on `node()`:

      iex> Kathikon.Dashboard.RPC.call(node(), :queue_status, [:default])
      %{queue: :default, paused: true}
      iex> Kathikon.Dashboard.RPC.call(node(), :pause_all, [])
      :ok

  For a remote node, pass its name:

      node = :"kathikon@10.0.0.5"
      {:ok, queues} = Kathikon.Dashboard.RPC.call(node, :queue_summary, [[]])
      {:ok, page} = Kathikon.Dashboard.RPC.call(node, :list_jobs, [[queue: :default, limit: 20]])
  """

  @default_timeout 5_000

  @typedoc """
  The error shapes `call/4` adds to the result of the remote function.

    * `{:error, :nodedown}`: the node could not be reached.
    * `{:error, {:badrpc, reason}}`: the call failed on the remote side or timed
      out. `reason` is `:timeout`, or `{:EXIT, term}` when the function raised or
      does not exist with that arity.
    * `{:error, {:rpc_not_allowed, fun}}`: `fun` is not in the allow-list.

  Examples: `{:error, :nodedown}`, `{:error, {:badrpc, :timeout}}`,
  `{:error, {:rpc_not_allowed, :delete_all}}`.
  """
  @type rpc_error ::
          {:error, :nodedown}
          | {:error, {:badrpc, term()}}
          | {:error, {:rpc_not_allowed, atom()}}

  @doc """
  Invokes `Kathikon.Dashboard.fun` with `args` on `node`, using `:rpc.call/5`.

  ## Arguments

    * `node` - the target node name (`t:node/0`). `node()` calls the local node.
    * `fun` - the name of a `Kathikon.Dashboard` function (`atom()`). It must be
      accepted by `allowed?/1`.
    * `args` - the argument list for the function, `[]` by default. Its length
      selects the arity. Pass a keyword list as one list element, for example
      `[[queue: :default]]`.
    * `timeout` - milliseconds to wait for the reply (`t:timeout/0`). Default `5000`.

  ## Returns

    * the value returned by `Kathikon.Dashboard.fun/length(args)`.
    * `{:error, :nodedown}` - the node is not reachable.
    * `{:error, {:badrpc, reason}}` - the call raised, timed out (`reason` is
      `:timeout`) or used an arity that the function does not have.
    * `{:error, {:rpc_not_allowed, fun}}` - `fun` is not allowed.

  ## Examples

      iex> Kathikon.Dashboard.RPC.call(node(), :states_for_tab, [:available])
      [:scheduled, :available]
      iex> {:ok, %{total: 0}} = Kathikon.Dashboard.RPC.call(node(), :list_jobs, [[queue: :default]])
      iex> Kathikon.Dashboard.RPC.call(node(), :delete_all, [])
      {:error, {:rpc_not_allowed, :delete_all}}
      iex> {:error, {:badrpc, _reason}} = Kathikon.Dashboard.RPC.call(node(), :pause_queue, [])
      iex> Kathikon.Dashboard.RPC.call(:"kathikon_missing@127.0.0.1", :queue_summary, [[]], 1_000)
      {:error, :nodedown}
  """
  @spec call(node(), atom(), [term()], timeout()) :: term() | rpc_error()
  def call(node, fun, args \\ [], timeout \\ @default_timeout)
      when is_atom(fun) and is_list(args) do
    if allowed?(fun) do
      case :rpc.call(node, Kathikon.Dashboard, fun, args, timeout) do
        {:badrpc, :nodedown} -> {:error, :nodedown}
        {:badrpc, reason} -> {:error, {:badrpc, reason}}
        result -> result
      end
    else
      {:error, {:rpc_not_allowed, fun}}
    end
  end

  @doc """
  Returns whether `call/4` may invoke the `Kathikon.Dashboard` function named `fun`.

  The check uses the name only, not the arity. The allow-list holds every
  public function of `Kathikon.Dashboard`: `:queue_summary`, `:list_jobs`,
  `:fetch_job`, `:state_tabs`, `:states_for_tab`, `:actions_for_state`,
  `:pause_all`, `:resume_all`, `:pause_queue`, `:resume_queue`, `:queue_status`,
  `:cancel_job`, `:retry_job`, `:rerun_job`, `:discard_job`, `:cancel_jobs`,
  `:retry_jobs`, `:rerun_jobs`, `:discard_jobs`, `:purge_jobs`, `:promote_now`
  and `:prune_now`.

  ## Arguments

    * `fun` - a function name (`atom()`).

  ## Returns

  `true` when `fun` is allowed, `false` otherwise.

  ## Examples

      iex> Kathikon.Dashboard.RPC.allowed?(:queue_summary)
      true
      iex> Kathikon.Dashboard.RPC.allowed?(:module_info)
      false
  """
  @spec allowed?(atom()) :: boolean()
  def allowed?(fun) when is_atom(fun) do
    fun in [
      :queue_summary,
      :list_jobs,
      :fetch_job,
      :state_tabs,
      :states_for_tab,
      :pause_all,
      :resume_all,
      :pause_queue,
      :resume_queue,
      :queue_status,
      :cancel_job,
      :retry_job,
      :rerun_job,
      :discard_job,
      :discard_jobs,
      :cancel_jobs,
      :retry_jobs,
      :rerun_jobs,
      :purge_jobs,
      :promote_now,
      :prune_now,
      :actions_for_state
    ]
  end
end
