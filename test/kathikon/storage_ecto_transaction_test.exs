defmodule Kathikon.Storage.EctoTransactionTest do
  # Enqueueing inside the app's own repo transaction (review 0.6.0, K-006).
  use ExUnit.Case, async: false

  alias Kathikon.Storage
  alias Kathikon.Storage.Ecto, as: EctoStorage
  alias Kathikon.Test.EctoSupport
  alias Kathikon.Workers.SuccessWorker

  @moduletag :ecto
  # Checks what another connection sees, so it cannot share a database with live
  # dispatchers.
  @moduletag :ecto_isolated
  @moduletag :capture_log

  setup do
    EctoStorage.setup()
    EctoStorage.clear_jobs!()
    Storage.set_test_backend!(EctoStorage)
    %{repo: EctoSupport.repo(), queue: :"tx_#{System.unique_integer([:positive])}"}
  end

  # What another process, on another connection, sees.
  defp fetch_elsewhere(id) do
    Task.async(fn ->
      Storage.set_test_backend!(EctoStorage)
      Storage.fetch(id)
    end)
    |> Task.await()
  end

  test "a job inserted in the app's transaction appears when it commits", %{repo: repo, queue: q} do
    {:ok, job} =
      repo.transaction(fn ->
        {:ok, job} = Kathikon.insert(SuccessWorker, %{"tx" => "commit"}, queue: q)
        assert fetch_elsewhere(job.id) == {:error, :not_found}
        job
      end)

    assert {:ok, %{state: :available}} = fetch_elsewhere(job.id)
  end

  test "a rollback removes the job, though :inserted already fired", %{repo: repo, queue: q} do
    test_pid = self()
    handler = "tx-inserted-#{System.unique_integer([:positive])}"

    :telemetry.attach(
      handler,
      [:kathikon, :job, :inserted],
      fn _, _, metadata, _ -> send(test_pid, {:inserted, metadata.job_id}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)

    assert {:error, {:rolled_back, id}} =
             repo.transaction(fn ->
               {:ok, job} = Kathikon.insert(SuccessWorker, %{"tx" => "rollback"}, queue: q)
               repo.rollback({:rolled_back, job.id})
             end)

    assert_received {:inserted, ^id}
    assert Storage.fetch(id) == {:error, :not_found}
  end

  test "Ecto.Multi can insert a job in a run step", %{repo: repo, queue: q} do
    assert {:ok, %{job: job}} =
             Ecto.Multi.new()
             |> Ecto.Multi.run(:job, fn _repo, _changes ->
               Kathikon.insert(SuccessWorker, %{"tx" => "multi"}, queue: q)
             end)
             |> repo.transaction()

    assert {:ok, _} = Storage.fetch(job.id)
  end

  test "a unique conflict with on_conflict: :error leaves the transaction usable", %{
    repo: repo,
    queue: q
  } do
    unique = [period: 60, on_conflict: :error]
    {:ok, first} = Kathikon.insert(SuccessWorker, %{"k" => 1}, queue: q, unique: unique)

    assert {:ok, {{:error, :unique}, second}} =
             repo.transaction(fn ->
               conflict = Kathikon.insert(SuccessWorker, %{"k" => 1}, queue: q, unique: unique)
               {:ok, second} = Kathikon.insert(SuccessWorker, %{"k" => 2}, queue: q)
               {conflict, second}
             end)

    assert {:ok, _} = Storage.fetch(first.id)
    assert {:ok, _} = Storage.fetch(second.id)
  end

  test "an id that exists leaves the transaction usable", %{repo: repo, queue: q} do
    {:ok, _} = Kathikon.insert(SuccessWorker, %{}, queue: q, id: "tx-taken")

    assert {:ok, {{:error, {:already_exists, "tx-taken"}}, other}} =
             repo.transaction(fn ->
               taken = Kathikon.insert(SuccessWorker, %{}, queue: q, id: "tx-taken")
               {:ok, other} = Kathikon.insert(SuccessWorker, %{}, queue: q)
               {taken, other}
             end)

    assert {:ok, _} = Storage.fetch(other.id)
  end
end
