defmodule Kathikon.PrunerFallbackStorage do
  # A pruner `:storage` module without `prune/2`, as a custom backend might be.
  @moduledoc false
  def prunable_jobs(_cutoff), do: :persistent_term.get({__MODULE__, :jobs}, [])

  def delete(id) do
    send(:persistent_term.get({__MODULE__, :test}), {:deleted, id})
    :ok
  end

  def clear_unique_index(_cutoff), do: 0
end

defmodule Kathikon.ApiTest do
  use ExUnit.Case, async: false

  import Mox

  alias Kathikon.{Job, Storage}

  setup :verify_on_exit!

  setup context do
    Kathikon.TestSupport.use_mock_storage!(context)
    :ok
  end

  defp sample_job(state \\ :scheduled) do
    Job.build(Kathikon.Workers.SuccessWorker, %{}, queue: :default)
    |> Map.put(:state, state)
  end

  test "cancel rejects completed jobs" do
    _job = sample_job(:completed)

    Mox.expect(Kathikon.Storage.Mock, :cancel_job, fn "id", _, _ ->
      {:error, {:invalid_state, :completed}}
    end)

    assert {:error, {:invalid_state, :completed}} = Kathikon.cancel("id")
  end

  test "cancel rejects running jobs" do
    _job = sample_job(:running)

    Mox.expect(Kathikon.Storage.Mock, :cancel_job, fn "id", _, _ ->
      {:error, :running}
    end)

    assert {:error, :executing} = Kathikon.cancel("id")
  end

  test "cancel rejects discarded jobs" do
    Mox.expect(Kathikon.Storage.Mock, :cancel_job, fn "id", _, _ ->
      {:error, {:invalid_state, :discarded}}
    end)

    assert {:error, {:invalid_state, :discarded}} = Kathikon.cancel("id")
  end

  test "cancel updates cancellable jobs" do
    job = sample_job(:scheduled)

    Mox.expect(Kathikon.Storage.Mock, :cancel_job, fn job_id, nil, _ ->
      assert job_id == job.id
      {:ok, %{job | state: :cancelled, cancelled_at: DateTime.utc_now()}}
    end)

    assert {:ok, cancelled} = Kathikon.cancel(job.id)
    assert cancelled.state == :cancelled
  end

  test "cancel updates retryable jobs" do
    job = sample_job(:retryable)

    Mox.expect(Kathikon.Storage.Mock, :cancel_job, fn "id", _, _ ->
      {:ok, Map.put(job, :state, :cancelled)}
    end)

    assert {:ok, cancelled} = Kathikon.cancel("id")
    assert cancelled.state == :cancelled
  end

  test "cancel updates available jobs" do
    job = sample_job(:available)

    Mox.expect(Kathikon.Storage.Mock, :cancel_job, fn "id", _, _ ->
      {:ok, Map.put(job, :state, :cancelled)}
    end)

    assert {:ok, cancelled} = Kathikon.cancel("id")
    assert cancelled.state == :cancelled
  end

  test "fetch and all delegate to storage" do
    job = sample_job()

    Mox.expect(Kathikon.Storage.Mock, :fetch, fn "id" -> {:ok, job} end)
    Mox.expect(Kathikon.Storage.Mock, :all, fn -> [job] end)

    assert {:ok, ^job} = Kathikon.fetch("id")
    assert Kathikon.all() == [job]
  end

  test "retry and rerun skip telemetry side effects on error" do
    Mox.expect(Kathikon.Storage.Mock, :retry_job, fn "id", _ -> {:error, :nope} end)
    assert {:error, :nope} = Kathikon.retry("id")

    job = sample_job(:dead)

    Mox.expect(Kathikon.Storage.Mock, :fetch, fn "dead" -> {:ok, job} end)

    Mox.expect(Kathikon.Storage.Mock, :insert, fn _ ->
      {:error, :insert_failed}
    end)

    assert {:error, :insert_failed} = Kathikon.rerun("dead")
  end

  test "cancel skips telemetry when storage returns an error" do
    Mox.expect(Kathikon.Storage.Mock, :cancel_job, fn "id", _, _ ->
      {:error, :nope}
    end)

    assert {:error, :nope} = Kathikon.cancel("id")
  end
end

defmodule Kathikon.SchedulerPrunerTest do
  use ExUnit.Case, async: false

  import Mox

  alias Kathikon.{Job, Pruner, Storage}
  alias Kathikon.Scheduler.Promoter

  @mock Kathikon.Storage.Mock

  setup :verify_on_exit!

  setup context do
    Kathikon.TestSupport.stub_storage_defaults!()

    {:ok, scheduler} =
      Promoter.start_link(interval: 60_000, storage: @mock, name: false)

    {:ok, pruner} =
      Pruner.start_link(interval: 60_000, storage: @mock, name: false)

    Mox.allow(@mock, self(), scheduler)
    Mox.allow(@mock, self(), pruner)

    on_exit(context, fn ->
      for pid <- [scheduler, pruner] do
        if Process.alive?(pid), do: GenServer.stop(pid)
      end
    end)

    %{scheduler: scheduler, pruner: pruner}
  end

  defp attach_handler(event, test_pid) do
    id = "test-#{System.unique_integer([:positive])}"

    :telemetry.attach(
      id,
      event,
      fn ev, measurements, metadata, pid ->
        send(pid, {:telemetry, ev, measurements, metadata})
      end,
      test_pid
    )

    on_exit(fn -> :telemetry.detach(id) end)
  end

  test "scheduler emits telemetry when jobs are promoted", %{scheduler: scheduler} do
    attach_handler([:kathikon, :scheduler, :tick], self())

    Mox.expect(@mock, :promote_scheduled, fn _ -> 2 end)

    send(scheduler, :tick)

    assert_receive {:telemetry, [:kathikon, :scheduler, :tick], %{promoted: 2}, %{}}
  end

  test "scheduler skips telemetry when nothing promoted", %{scheduler: scheduler} do
    Mox.expect(@mock, :promote_scheduled, fn _ -> 0 end)
    send(scheduler, :tick)
    refute_receive {:telemetry, _, _, _}, 50
  end

  test "pruner deletes terminal jobs and emits telemetry", %{pruner: pruner} do
    job = Job.build(Kathikon.Workers.SuccessWorker, %{}, queue: :default)

    attach_handler([:kathikon, :job, :prune], self())

    Mox.expect(@mock, :prune, fn _cutoff, 500 ->
      {1, [%{id: job.id, queue: :default, state: :completed}]}
    end)

    send(pruner, :tick)

    assert_receive {:telemetry, [:kathikon, :job, :prune], %{},
                    %{job_id: id, queue: :default, state: :completed}}

    assert id == job.id
  end

  test "pruner emits tick telemetry when jobs are pruned", %{pruner: pruner} do
    attach_handler([:kathikon, :pruner, :tick], self())

    Mox.expect(@mock, :prune, fn _, _ ->
      {1, [%{id: "j1", queue: :default, state: :completed}]}
    end)

    send(pruner, :tick)

    assert_receive {:telemetry, [:kathikon, :pruner, :tick], %{pruned: 1, unique_cleared: 0}, %{}}
  end

  test "pruner deletes batches until one comes back short", %{pruner: pruner} do
    attach_handler([:kathikon, :pruner, :tick], self())
    Application.put_env(:kathikon, :prune_batch_size, 2)
    on_exit(fn -> Application.delete_env(:kathikon, :prune_batch_size) end)

    batch = fn ids ->
      {length(ids), Enum.map(ids, &%{id: &1, queue: :default, state: :completed})}
    end

    Mox.expect(@mock, :prune, fn _, 2 -> batch.(["a", "b"]) end)
    Mox.expect(@mock, :prune, fn _, 2 -> batch.(["c", "d"]) end)
    Mox.expect(@mock, :prune, fn _, 2 -> batch.(["e"]) end)

    send(pruner, :tick)

    assert_receive {:telemetry, [:kathikon, :pruner, :tick], %{pruned: 5}, %{}}
  end

  test "pruner falls back to prunable_jobs and delete for a storage without prune/2" do
    job = Job.build(Kathikon.Workers.SuccessWorker, %{}, queue: :default)
    :persistent_term.put({Kathikon.PrunerFallbackStorage, :jobs}, [job])
    :persistent_term.put({Kathikon.PrunerFallbackStorage, :test}, self())

    on_exit(fn ->
      :persistent_term.erase({Kathikon.PrunerFallbackStorage, :jobs})
      :persistent_term.erase({Kathikon.PrunerFallbackStorage, :test})
    end)

    {:ok, pruner} =
      Pruner.start_link(interval: 60_000, storage: Kathikon.PrunerFallbackStorage, name: false)

    attach_handler([:kathikon, :job, :prune], self())
    send(pruner, :tick)

    assert_receive {:deleted, id}
    assert id == job.id
    assert_receive {:telemetry, [:kathikon, :job, :prune], %{}, %{job_id: ^id}}
    GenServer.stop(pruner)
  end

  test "pruner emits tick telemetry when only index rows are cleared", %{pruner: pruner} do
    attach_handler([:kathikon, :pruner, :tick], self())

    Mox.expect(@mock, :prune, fn _, _ -> {0, []} end)
    Mox.expect(@mock, :clear_unique_index, fn %DateTime{} -> 3 end)

    send(pruner, :tick)

    assert_receive {:telemetry, [:kathikon, :pruner, :tick], %{pruned: 0, unique_cleared: 3}, %{}}
  end

  test "pruner skips tick telemetry when nothing is pruned or cleared", %{pruner: pruner} do
    attach_handler([:kathikon, :pruner, :tick], self())

    Mox.expect(@mock, :prune, fn _, _ -> {0, []} end)
    Mox.expect(@mock, :clear_unique_index, fn _ -> 0 end)

    send(pruner, :tick)
    _ = :sys.get_state(pruner)

    refute_received {:telemetry, [:kathikon, :pruner, :tick], _, _}
  end

  test "storage facade delegates lifecycle functions to the configured backend" do
    Mox.expect(@mock, :setup, fn -> :ok end)
    Mox.expect(@mock, :clear_jobs!, fn -> :ok end)
    Mox.expect(@mock, :reset!, fn -> :ok end)

    assert :ok = Storage.with_backend(@mock, fn -> Storage.setup() end)
    assert :ok = Storage.with_backend(@mock, fn -> Storage.clear_jobs!() end)
    assert :ok = Storage.with_backend(@mock, fn -> Storage.reset!() end)
  end
end

defmodule Kathikon.StubsTest do
  use ExUnit.Case, async: true

  test "lifeline start is not implemented" do
    assert {:error, :not_implemented} = Kathikon.Lifeline.start_link()
  end
end
