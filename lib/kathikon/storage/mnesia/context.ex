defmodule Kathikon.Storage.Mnesia.Context do
  @moduledoc """
  The transaction boundary of `Kathikon.Storage.Mnesia`.

  The Mnesia backend never calls `:mnesia.transaction/1` or `:mnesia.abort/1`
  directly. It calls `transaction/1` and `abort/1` in this module, which forward to the
  module named by the `:mnesia_context` setting. The default module runs the real
  Mnesia functions.

  Replace it to observe transactions (timing, counting, logging) or, in tests, to
  force a failure that Mnesia would not produce on its own:

      config :kathikon, mnesia_context: MyApp.TimedContext

  ## The contract

    * `c:transaction/1` runs a zero-arity function inside a transaction and returns
      `{:atomic, result}` when it finishes, or `{:aborted, reason}` when it aborts. The
      function may run more than once, because Mnesia restarts a transaction that
      conflicts with another. It must not have side effects.
    * `c:abort/1` aborts the running transaction with `reason`. It does not return, so
      `c:transaction/1` returns `{:aborted, reason}`.

  The backend turns `{:atomic, value}` into `{:ok, value}` and `{:aborted, reason}` into
  `{:error, reason}`. A replacement must keep the Mnesia result shapes.

  ## Example

  This context emits a `:telemetry` event with the duration of each transaction:

  ```elixir
  defmodule MyApp.TimedContext do
    @behaviour Kathikon.Storage.Mnesia.Context

    @impl true
    def transaction(fun) do
      started = System.monotonic_time()
      result = :mnesia.transaction(fun)
      duration = System.monotonic_time() - started
      :telemetry.execute([:my_app, :mnesia, :transaction], %{duration: duration}, %{})
      result
    end

    @impl true
    def abort(reason), do: :mnesia.abort(reason)
  end
  ```

  ## Examples

  The functions in this module forward to the configured context:

      iex> Kathikon.Storage.Mnesia.Context.transaction(fn -> :done end)
      {:atomic, :done}
      iex> Kathikon.Storage.Mnesia.Context.transaction(fn ->
      ...>   Kathikon.Storage.Mnesia.Context.abort(:nope)
      ...> end)
      {:aborted, :nope}
  """

  @typedoc """
  The result of a transaction: `{:atomic, result}` when the function returned, or
  `{:aborted, reason}` when it aborted.

  Examples: `{:atomic, :ok}` and `{:aborted, :not_found}`.
  """
  @type result :: {:atomic, term()} | {:aborted, term()}

  @doc """
  Runs `fun` in a transaction.

  ## Arguments

    * `fun` - a zero-arity function. It runs inside the transaction and may run again
      if Mnesia restarts the transaction.

  ## Returns

    * `{:atomic, value}` - `fun` returned `value`.
    * `{:aborted, reason}` - the transaction was aborted, by `c:abort/1` or by an
      error inside `fun`.

  ```elixir
  {:atomic, :ok} = MyApp.TimedContext.transaction(fn -> :ok end)
  ```
  """
  @callback transaction((-> term())) :: result()

  @doc """
  Aborts the running transaction.

  Call it only inside the function passed to `c:transaction/1`. It does not return.

  ## Arguments

    * `reason` - any term. It becomes the `reason` of the `{:aborted, reason}` result.

  ```elixir
  {:aborted, :not_found} =
    MyApp.TimedContext.transaction(fn -> MyApp.TimedContext.abort(:not_found) end)
  ```
  """
  @callback abort(term()) :: no_return()

  @doc """
  Runs `fun` in a transaction, through the configured context module.

  ## Arguments

    * `fun` - a zero-arity function, as for `c:transaction/1`.

  ## Returns

  `{:atomic, value}` or `{:aborted, reason}`, as `c:transaction/1`.

  ## Examples

      iex> Kathikon.Storage.Mnesia.Context.transaction(fn -> 1 + 1 end)
      {:atomic, 2}
  """
  @spec transaction((-> term())) :: result()
  def transaction(fun) when is_function(fun, 0), do: impl().transaction(fun)

  @doc """
  Aborts the running transaction, through the configured context module.

  Call it inside the function passed to `transaction/1`. It does not return.

  ## Arguments

    * `reason` - any term, returned as `{:aborted, reason}` by `transaction/1`.

  ## Examples

      iex> Kathikon.Storage.Mnesia.Context.transaction(fn ->
      ...>   Kathikon.Storage.Mnesia.Context.abort({:invalid_state, :running})
      ...> end)
      {:aborted, {:invalid_state, :running}}
  """
  @spec abort(term()) :: no_return()
  def abort(reason), do: impl().abort(reason)

  defp impl do
    Application.get_env(:kathikon, :mnesia_context, Kathikon.Storage.Mnesia.Context.Default)
  end
end

defmodule Kathikon.Storage.Mnesia.Context.Default do
  @moduledoc false
  @behaviour Kathikon.Storage.Mnesia.Context

  @dialyzer {:no_return, abort: 1}

  @impl true
  def transaction(fun), do: :mnesia.transaction(fun)

  @impl true
  def abort(reason), do: :mnesia.abort(reason)
end
