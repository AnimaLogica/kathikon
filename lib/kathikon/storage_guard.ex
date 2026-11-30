defmodule Kathikon.StorageGuard do
  @moduledoc false

  # Runs the storage calls of Kathikon's periodic processes (dispatcher poll and
  # job results, promoter, pruner, cron tick) so that a database that is briefly
  # unreachable does not crash them.
  #
  # Only errors that retrying can fix are caught: a lost or unavailable
  # connection (`DBConnection.ConnectionError`), an error reported by the
  # database driver (`Postgrex.Error`, `MyXQL.Error`, `Exqlite.Error`), and an
  # exit because a pool or repo process is gone or did not answer in time. Any
  # other exception or exit is a bug, and it still crashes the caller.
  #
  # A caught error is logged at `:warning`, emitted as
  # `[:kathikon, :storage, :error]`, and returned as
  # `{:error, {:storage_unavailable, error}}`. The caller backs off with
  # `next_interval/2` and tries again later.

  require Logger

  alias Kathikon.Telemetry

  @retryable_errors [
    DBConnection.ConnectionError,
    Postgrex.Error,
    MyXQL.Error,
    Exqlite.Error
  ]

  # The longest a process waits between attempts while storage keeps failing,
  # unless its own interval is longer.
  @max_backoff 30_000

  @type unavailable :: {:error, {:storage_unavailable, term()}}

  @doc false
  @spec run(atom(), (-> result)) :: result | unavailable when result: term()
  def run(operation, fun) when is_atom(operation) and is_function(fun, 0) do
    fun.()
  rescue
    error ->
      if retryable_error?(error) do
        unavailable(operation, error)
      else
        reraise error, __STACKTRACE__
      end
  catch
    :exit, reason ->
      if retryable_exit?(reason) do
        unavailable(operation, {:exit, reason})
      else
        exit(reason)
      end
  end

  @doc false
  # True for an exception that a retry can fix.
  @spec retryable_error?(term()) :: boolean()
  def retryable_error?(%{__struct__: module, __exception__: true}),
    do: module in @retryable_errors

  def retryable_error?(_), do: false

  @doc false
  # The interval to wait after `failures` failures in a row: the base interval
  # doubled once per failure, capped at 30 seconds (or at the base interval when
  # that is longer). With no failures it is the base interval.
  @spec next_interval(pos_integer(), non_neg_integer()) :: pos_integer()
  def next_interval(base, 0), do: base

  def next_interval(base, failures) when failures > 0 do
    cap = max(base, @max_backoff)
    # Stop doubling well before the integer gets large.
    min(base * Integer.pow(2, min(failures, 16)), cap)
  end

  defp retryable_exit?({:noproc, _}), do: true
  defp retryable_exit?({:timeout, _}), do: true
  defp retryable_exit?(_), do: false

  defp unavailable(operation, error) do
    Logger.warning(
      "[kathikon] storage unavailable during #{operation}: #{describe(error)}. Retrying later."
    )

    Telemetry.event([:storage, :error], %{count: 1}, %{
      operation: operation,
      error: error,
      node: node()
    })

    {:error, {:storage_unavailable, error}}
  end

  defp describe({:exit, reason}), do: "exit #{inspect(reason)}"
  defp describe(error) when is_exception(error), do: Exception.message(error)
end
