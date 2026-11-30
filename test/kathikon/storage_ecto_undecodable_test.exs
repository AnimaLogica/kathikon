defmodule Kathikon.Storage.EctoUndecodableTest do
  # Jobs whose payload this node cannot decode (review 0.6.0, K-003).
  use ExUnit.Case, async: false

  alias Kathikon.{Job, Storage, Unique}
  alias Kathikon.Storage.Ecto, as: EctoStorage
  alias Kathikon.Storage.Undecodable
  alias Kathikon.Test.EctoSupport
  alias Kathikon.Workers.SuccessWorker

  @moduletag :ecto
  # Rewrites payloads in SQL, so it cannot share a database with live dispatchers.
  @moduletag :ecto_isolated
  @moduletag :capture_log

  # Two atom names of the same length. The first exists because this file
  # mentions it as an atom; the second is only ever written as a string, so no
  # atom by that name exists on the node, as after a deploy that removed the
  # module that used it.
  @present :zz_kathikon_present_atom_a
  @missing "zz_kathikon_missing_atom_q"

  setup do
    EctoStorage.setup()
    EctoStorage.clear_jobs!()
    Undecodable.clear()
    Storage.set_test_backend!(EctoStorage)
    on_exit(fn -> Application.delete_env(:kathikon, :undecodable) end)

    test_pid = self()
    id = "undecodable-#{System.unique_integer([:positive])}"

    :telemetry.attach(
      id,
      [:kathikon, :job, :undecodable],
      fn _event, measurements, metadata, _ ->
        send(test_pid, {:undecodable, measurements, metadata})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(id) end)
    %{queue: :"undecodable_#{System.unique_integer([:positive])}"}
  end

  defp insert!(queue, opts \\ []) do
    {:ok, job} = Storage.insert(Job.build(SuccessWorker, %{"n" => 1}, [queue: queue] ++ opts))
    job
  end

  # Inserts a job whose args hold an atom, then rewrites the atom in the stored
  # payload to one that does not exist on this node.
  defp insert_unreadable!(queue, opts \\ []) do
    {:ok, job} =
      Storage.insert(Job.build(SuccessWorker, %{"mode" => @present}, [queue: queue] ++ opts))

    corrupt!(job.id)
    job
  end

  defp corrupt!(id) do
    %{rows: [[payload]]} =
      EctoSupport.query!("SELECT payload FROM kathikon_jobs WHERE id = $1", [id])

    patched = :binary.replace(payload, Atom.to_string(@present), @missing)
    assert patched != payload
    EctoSupport.query!("UPDATE kathikon_jobs SET payload = $1 WHERE id = $2", [patched, id])
    :ok
  end

  defp state_column(id) do
    %{rows: [[state]]} = EctoSupport.query!("SELECT state FROM kathikon_jobs WHERE id = $1", [id])
    state
  end

  defp claimant,
    do: %{node: node(), pid: "test", claimed_at: DateTime.utc_now(), dispatcher_id: self()}

  defp claim(queue, limit) do
    {:ok, jobs} = EctoStorage.claim_and_start_available_jobs(queue, limit, claimant())
    Enum.map(jobs, & &1.id)
  end

  test "a claim skips an unreadable job, claims the others and reports it once", %{queue: queue} do
    bad = insert_unreadable!(queue)
    good = insert!(queue)

    assert claim(queue, 10) == [good.id]
    assert state_column(bad.id) == "available"

    assert_receive {:undecodable, %{count: 1},
                    %{job_id: id, queue: ^queue, worker: worker, action: :skipped}}

    assert id == bad.id
    assert worker == "Elixir.Kathikon.Workers.SuccessWorker"

    assert claim(queue, 10) == []
    refute_received {:undecodable, _, _}
    assert state_column(bad.id) == "available"
  end

  test "unreadable jobs at the head of a queue do not block the job behind them", %{queue: queue} do
    for _ <- 1..3, do: insert_unreadable!(queue, priority: 9)
    good = insert!(queue, priority: 0)

    claimed = Enum.flat_map(1..3, fn _ -> claim(queue, 2) end)
    assert claimed == [good.id]
  end

  test "with undecodable: :cancel the claim cancels the job", %{queue: queue} do
    Application.put_env(:kathikon, :undecodable, :cancel)
    bad = insert_unreadable!(queue)

    assert claim(queue, 10) == []
    assert state_column(bad.id) == "cancelled"
    assert_receive {:undecodable, _, %{job_id: id, action: :cancelled}}
    assert id == bad.id
    assert {:ok, history} = Storage.list_history(bad.id)
    assert :cancelled in Enum.map(history, & &1.event)
  end

  test "listings return a stub built from the columns", %{queue: queue} do
    bad = insert_unreadable!(queue)
    good = insert!(queue)

    assert {:ok, jobs} = Storage.list_jobs(queue: queue)
    assert Enum.map(jobs, & &1.id) == [bad.id, good.id]
    stub = hd(jobs)

    assert %Job{
             queue: ^queue,
             worker: "Elixir.Kathikon.Workers.SuccessWorker",
             state: :available,
             args: %{},
             error: :undecodable
           } = stub

    assert {:ok, %{jobs: page, total: 2}} = Storage.list_jobs_page(queue: queue)
    assert bad.id in Enum.map(page, & &1.id)
    assert bad.id in Enum.map(Storage.all(), & &1.id)
  end

  test "fetch reports an unreadable job", %{queue: queue} do
    bad = insert_unreadable!(queue)
    assert Storage.fetch(bad.id) == {:error, :undecodable}
  end

  test "cancel works on an unreadable job by its columns", %{queue: queue} do
    bad = insert_unreadable!(queue)

    assert {:ok, %Job{state: :cancelled}} = Storage.cancel_job(bad.id, :manual, %{})
    assert state_column(bad.id) == "cancelled"
    assert {:error, {:invalid_state, :cancelled}} = Storage.cancel_job(bad.id, :again, %{})
  end

  test "discard works on an unreadable dead job by its columns", %{queue: queue} do
    # The job becomes dead while it is still readable, then its payload is
    # corrupted, as for a job whose worker a later deploy removed.
    {:ok, job} =
      Storage.insert(Job.build(SuccessWorker, %{"mode" => @present}, queue: queue))

    assert claim(queue, 1) == [job.id]
    {:ok, _} = Storage.move_to_dead_letter(job.id, :boom, %{})
    corrupt!(job.id)

    assert {:ok, %Job{state: :discarded}} = Storage.discard_job(job.id, :manual, %{})
    assert state_column(job.id) == "discarded"
  end

  test "promotion moves an unreadable scheduled job by its columns", %{queue: queue} do
    at = DateTime.add(DateTime.utc_now(), 1, :second)
    bad = insert_unreadable!(queue, schedule_at: at)
    good = insert!(queue, schedule_at: at)

    assert Storage.promote_scheduled(DateTime.add(at, 1, :second)) == 2
    assert state_column(bad.id) == "available"
    assert {:ok, %Job{state: :available}} = Storage.fetch(good.id)
  end

  test "an unreadable job still blocks a unique duplicate", %{queue: queue} do
    unique = Unique.resolve(SuccessWorker, unique: [period: 60])
    job = Job.build(SuccessWorker, %{"mode" => @present}, queue: queue)
    {:ok, prepared} = Unique.prepare(job, unique)
    {:ok, first} = Storage.insert_prepared(job, prepared)
    corrupt!(first.id)

    duplicate = Job.build(SuccessWorker, %{"mode" => @present}, queue: queue)
    {:ok, prepared} = Unique.prepare(duplicate, unique)
    assert {:ok, existing} = Storage.insert_prepared(duplicate, prepared)
    assert existing.id == first.id
    assert existing.error == :undecodable
  end

  test "an unreadable finished job is prunable", %{queue: queue} do
    bad = insert_unreadable!(queue)
    {:ok, _} = Storage.cancel_job(bad.id, :manual, %{})
    cutoff = DateTime.add(DateTime.utc_now(), 60, :second)

    assert [%Job{state: :cancelled, error: :undecodable} = stub] = Storage.prunable_jobs(cutoff)
    assert stub.id == bad.id
    assert :ok = Storage.delete(bad.id)
    assert Storage.fetch(bad.id) == {:error, :not_found}
  end
end
