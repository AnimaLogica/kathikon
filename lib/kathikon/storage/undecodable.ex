defmodule Kathikon.Storage.Undecodable do
  @moduledoc false

  # Remembers, on this node, the stored jobs whose payload this node cannot
  # decode (see "Jobs this node cannot read" in `Kathikon.Storage.Ecto`).
  #
  # A claim leaves such a row `available`, because another node, running a
  # different release, may be able to run it. Remembering the id lets later
  # claims on this node leave the row out, so a few unreadable rows at the head
  # of a queue cannot block the jobs behind them, and lets the backend report
  # each row once instead of on every poll.
  #
  # Ids expire after 10 minutes, so a node that gains the missing module in a
  # later deploy picks the job up, and at most 1_000 are kept. The table is a
  # named public ETS table owned by this process, which `Kathikon.Runtime`
  # starts. Without it (storage used outside the runtime), nothing is
  # remembered: `skip_ids/1` returns `[]` and `remember/2` always returns `true`.

  use GenServer

  @table :kathikon_undecodable
  @ttl_ms 600_000
  @max_entries 1_000

  @doc false
  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @impl true
  def init(_opts) do
    _table = :ets.new(@table, [:named_table, :public, :set, read_concurrency: true])
    {:ok, nil}
  end

  @doc false
  # The ids of `queue` (the queue column, a string) to leave out of claims.
  @spec skip_ids(String.t()) :: [String.t()]
  def skip_ids(queue) when is_binary(queue) do
    now = now()
    :ets.select(@table, [{{:"$1", queue, :"$2"}, [{:>, :"$2", now}], [:"$1"]}])
  rescue
    ArgumentError -> []
  end

  @doc false
  # Records an unreadable job. Returns `true` when this node had not recorded
  # it yet (or the record expired), so the caller reports it once.
  @spec remember(String.t(), String.t()) :: boolean()
  def remember(id, queue) when is_binary(id) and is_binary(queue) do
    now = now()

    case :ets.lookup(@table, id) do
      [{^id, _queue, expires}] when expires > now ->
        false

      _missing_or_expired ->
        if room?(now), do: :ets.insert(@table, {id, queue, now + @ttl_ms})
        true
    end
  rescue
    ArgumentError -> true
  end

  @doc false
  # Forgets every recorded id. For tests.
  @spec clear() :: :ok
  def clear do
    :ets.delete_all_objects(@table)
    :ok
  rescue
    ArgumentError -> :ok
  end

  defp room?(now) do
    if :ets.info(@table, :size) < @max_entries do
      true
    else
      :ets.select_delete(@table, [{{:_, :_, :"$1"}, [{:"=<", :"$1", now}], [true]}])
      :ets.info(@table, :size) < @max_entries
    end
  end

  defp now, do: System.monotonic_time(:millisecond)
end
