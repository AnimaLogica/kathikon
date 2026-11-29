defmodule Kathikon.Storage.Ecto.MySQLTest do
  use ExUnit.Case, async: false

  alias Kathikon.Storage.Ecto, as: EctoStorage
  alias Kathikon.Storage.Ecto.Dialect.MySQL
  alias Kathikon.Storage.Ecto.JobRecord
  alias Kathikon.Test.EctoSupport

  @moduletag :ecto
  @moduletag :mysql_only

  setup do
    EctoStorage.setup()
    repo = EctoSupport.repo()
    repo.delete_all(JobRecord)
    on_exit(fn -> repo.delete_all(JobRecord) end)
    {:ok, repo: repo}
  end

  defp deadlock_error do
    %MyXQL.Error{message: "deadlock", mysql: %{code: 1213, name: nil}}
  end

  describe "transaction/2" do
    test "retries a transaction that InnoDB rolled back for a deadlock", %{repo: repo} do
      runs = :counters.new(1, [])

      result =
        MySQL.transaction(repo, fn ->
          :counters.add(runs, 1, 1)
          if :counters.get(runs, 1) < 3, do: raise(deadlock_error())
          :done
        end)

      assert result == {:ok, :done}
      assert :counters.get(runs, 1) == 3
    end

    test "gives up after three attempts", %{repo: repo} do
      runs = :counters.new(1, [])

      assert_raise MyXQL.Error, fn ->
        MySQL.transaction(repo, fn ->
          :counters.add(runs, 1, 1)
          raise deadlock_error()
        end)
      end

      assert :counters.get(runs, 1) == 3
    end

    test "does not retry other errors", %{repo: repo} do
      runs = :counters.new(1, [])

      assert_raise ArgumentError, fn ->
        MySQL.transaction(repo, fn ->
          :counters.add(runs, 1, 1)
          raise ArgumentError, "boom"
        end)
      end

      assert :counters.get(runs, 1) == 1
    end

    test "runs at READ COMMITTED", %{repo: repo} do
      # `@@transaction_isolation` reports the session default, so ask InnoDB about the
      # running transaction instead. It lists a transaction once it has touched a table.
      {:ok, %{rows: [[level]]}} =
        MySQL.transaction(repo, fn ->
          lock_stripe(repo, 0)

          repo.query!(
            "SELECT trx_isolation_level FROM information_schema.innodb_trx " <>
              "WHERE trx_mysql_thread_id = CONNECTION_ID()",
            []
          )
        end)

      assert level == "READ COMMITTED"
    end

    test "a real deadlock between two transactions is retried", %{repo: repo} do
      parent = self()

      worker = fn name, first, second ->
        Task.async(fn ->
          MySQL.transaction(repo, fn ->
            lock_stripe(repo, first)

            # Only the first run waits, so both transactions hold their first lock
            # before either asks for the second one.
            unless Process.get(:ran) do
              Process.put(:ran, true)
              send(parent, {:locked, name})
              receive do: (:go -> :ok)
            end

            Process.put(:runs, (Process.get(:runs) || 0) + 1)
            lock_stripe(repo, second)
            Process.get(:runs)
          end)
        end)
      end

      a = worker.(:a, 1, 2)
      b = worker.(:b, 2, 1)

      assert_receive {:locked, _}, 5_000
      assert_receive {:locked, _}, 5_000
      send(a.pid, :go)
      send(b.pid, :go)

      results = Enum.map([a, b], &Task.await(&1, 30_000))

      assert [{:ok, _}, {:ok, _}] = results
      # InnoDB picked one victim, which ran again.
      assert Enum.sum(for {:ok, runs} <- results, do: runs) >= 3
    end
  end

  describe "lock_fingerprints/2" do
    test "a second caller waits for the first to finish", %{repo: repo} do
      parent = self()

      holder =
        Task.async(fn ->
          MySQL.transaction(repo, fn ->
            MySQL.lock_fingerprints(repo, ["same"])
            send(parent, :held)
            receive do: (:release -> :ok)
          end)
        end)

      assert_receive :held, 5_000

      waiter =
        Task.async(fn ->
          MySQL.transaction(repo, fn ->
            MySQL.lock_fingerprints(repo, ["same"])
            send(parent, :waiter_locked)
          end)
        end)

      refute_receive :waiter_locked, 300
      send(holder.pid, :release)
      assert_receive :waiter_locked, 5_000

      assert {:ok, _} = Task.await(holder)
      assert {:ok, _} = Task.await(waiter)
    end

    test "callers locking the same fingerprints in different orders do not deadlock",
         %{repo: repo} do
      fingerprints = for n <- 1..12, do: "fingerprint-#{n}"

      results =
        1..24
        |> Task.async_stream(
          fn n ->
            order = if rem(n, 2) == 0, do: fingerprints, else: Enum.reverse(fingerprints)
            MySQL.transaction(repo, fn -> MySQL.lock_fingerprints(repo, order) end)
          end,
          max_concurrency: 8,
          timeout: 30_000
        )
        |> Enum.map(fn {:ok, result} -> result end)

      assert Enum.all?(results, &match?({:ok, :ok}, &1))
    end
  end

  describe "insert_new_ids/3" do
    test "returns the ids it inserted and leaves existing rows alone", %{repo: repo} do
      repo.insert_all(JobRecord, [row("existing")])

      assert MySQL.insert_new_ids(repo, JobRecord, [row("existing"), row("fresh")]) == ["fresh"]
      assert repo.aggregate(JobRecord, :count) == 2
    end

    test "falls back to single inserts when the chunk repeats an id", %{repo: repo} do
      ids = MySQL.insert_new_ids(repo, JobRecord, [row("a"), row("a"), row("b")])

      assert Enum.sort(ids) == ["a", "b"]
      assert repo.aggregate(JobRecord, :count) == 2
    end
  end

  describe "insert_row/3" do
    test "tells a new row from a duplicate", %{repo: repo} do
      assert MySQL.insert_row(repo, JobRecord, row("one")) == :inserted
      assert MySQL.insert_row(repo, JobRecord, row("one")) == :exists
    end
  end

  defp lock_stripe(repo, stripe) do
    repo.query!("SELECT id FROM kathikon_locks WHERE id = ? FOR UPDATE", [stripe])
  end

  defp row(id) do
    now = DateTime.utc_now() |> DateTime.truncate(:microsecond)
    # `utc_now/0` can carry fewer than six digits of precision.
    now = %{now | microsecond: {elem(now.microsecond, 0), 6}}

    %{
      id: id,
      queue: "mysql_test",
      worker: "Worker",
      state: "available",
      priority: 0,
      available_at: now,
      scheduled_at: nil,
      finished_at: now,
      batch_id: nil,
      parent_job_id: nil,
      payload: :erlang.term_to_binary(%{id: id}),
      inserted_at: now,
      unique_fingerprint: nil
    }
  end
end
