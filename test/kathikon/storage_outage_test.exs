defmodule Kathikon.StorageOutageBackend do
  # A backend whose every call fails the way an Ecto repo does while the
  # database is unreachable.
  @moduledoc false
  defp down!, do: raise(DBConnection.ConnectionError, "connection not available (test)")
  def claim_and_start_available_jobs(_queue, _limit, _claimant), do: down!()
  def claim_available_jobs(_queue, _limit, _claimant), do: down!()
  def promote_scheduled(_now), do: down!()
  def prunable_jobs(_cutoff), do: down!()
  def clear_unique_index(_cutoff), do: down!()
  def list_schedules, do: down!()
  def complete_job(_id, _result, _meta), do: down!()
  def fail_job(_id, _reason, _meta), do: down!()
  def discard_job(_id, _reason, _meta), do: down!()
  def defer_job(_id, _at, _meta), do: down!()
  def record_batch_child_finished(_job), do: down!()
end

defmodule Kathikon.StorageOutageTest do
  # Storage errors in the periodic processes (review 0.6.0, K-002).
  use ExUnit.Case, async: false

  @moduletag :capture_log

  import Mox

  alias Kathikon.{Dispatcher, Job, QueueControl, Runtime, StorageGuard}
  alias Kathikon.Runtime.SetupRetry

  @mock Kathikon.Storage.Mock

  setup :verify_on_exit!

  defp connection_error, do: DBConnection.ConnectionError.exception("connection refused (test)")

  defp attach(events) do
    test_pid = self()
    id = "storage-outage-#{System.unique_integer([:positive])}"

    :telemetry.attach_many(
      id,
      events,
      fn event, measurements, metadata, _ ->
        send(test_pid, {:telemetry, event, measurements, metadata})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(id) end)
  end

  defp dispatchers do
    Registry.select(Kathikon.Registry, [{{{:dispatcher, :"$1"}, :_, :_}, [], [:"$1"]}])
  end

  defp configured_dispatchers_restarted?(old_queue_sup, configured) do
    queue_pid = Process.whereis(Kathikon.Queue)

    is_pid(queue_pid) and queue_pid != old_queue_sup and
      Enum.all?(configured, &dispatcher_child_of_queue?/1)
  end

  defp dispatcher_child_of_queue?(name) do
    case Registry.lookup(Kathikon.Registry, {:dispatcher, name}) do
      [{pid, _}] ->
        children = DynamicSupervisor.which_children(Kathikon.Queue)
        Enum.any?(children, &match?({_, ^pid, _, _}, &1))

      _ ->
        false
    end
  end

  defp wait_until(fun, timeout \\ 2_000) do
    await(fun, System.monotonic_time(:millisecond) + timeout)
  end

  defp await(fun, deadline) do
    cond do
      fun.() ->
        :ok

      System.monotonic_time(:millisecond) > deadline ->
        flunk("condition not met in time")

      true ->
        Process.sleep(20)
        await(fun, deadline)
    end
  end

  describe "StorageGuard" do
    test "returns the result when the call succeeds" do
      assert StorageGuard.run(:claim, fn -> {:ok, []} end) == {:ok, []}
    end

    test "turns a connection error into :storage_unavailable and emits an event" do
      attach([[:kathikon, :storage, :error]])
      error = connection_error()

      assert {:error, {:storage_unavailable, ^error}} =
               StorageGuard.run(:promote, fn -> raise error end)

      assert_receive {:telemetry, [:kathikon, :storage, :error], %{count: 1},
                      %{operation: :promote, error: ^error}}
    end

    test "turns an exit from a missing or slow process into :storage_unavailable" do
      assert {:error, {:storage_unavailable, {:exit, {:noproc, _}}}} =
               StorageGuard.run(:claim, fn -> GenServer.call(:kathikon_no_such_process, :x) end)

      assert {:error, {:storage_unavailable, {:exit, {:timeout, _}}}} =
               StorageGuard.run(:claim, fn -> exit({:timeout, {GenServer, :call, []}}) end)
    end

    test "re-raises an error that retrying cannot fix" do
      assert_raise FunctionClauseError, fn ->
        StorageGuard.run(:claim, fn -> raise FunctionClauseError end)
      end

      assert catch_exit(StorageGuard.run(:claim, fn -> exit(:boom) end)) == :boom
    end

    test "next_interval doubles after each failure up to 30 seconds" do
      assert StorageGuard.next_interval(200, 0) == 200
      assert StorageGuard.next_interval(200, 1) == 400
      assert StorageGuard.next_interval(200, 3) == 1_600
      assert StorageGuard.next_interval(200, 50) == 30_000
      # A base interval above the cap stays as it is.
      assert StorageGuard.next_interval(60_000, 4) == 60_000
    end
  end

  describe "an outage of the configured backend" do
    test "leaves the supervisor and the dispatchers running, and work resumes" do
      attach([[:kathikon, :storage, :error]])
      supervisor = Process.whereis(Kathikon.Supervisor)
      before = Enum.sort(dispatchers())
      assert before != []

      original = Application.get_env(:kathikon, :storage_backend)
      on_exit(fn -> Application.put_env(:kathikon, :storage_backend, original) end)
      Application.put_env(:kathikon, :storage_backend, Kathikon.StorageOutageBackend)

      # Three seconds is far beyond the restart limit of three crashes in five
      # seconds at the test poll interval of 50 ms.
      assert_receive {:telemetry, [:kathikon, :storage, :error], _, %{operation: :claim}}, 1_000
      Process.sleep(3_000)
      Application.put_env(:kathikon, :storage_backend, original)

      assert Process.whereis(Kathikon.Supervisor) == supervisor
      assert Enum.sort(dispatchers()) == before

      {:ok, job} = Kathikon.insert(Kathikon.Workers.SuccessWorker, %{}, queue: :default)

      # The dispatchers back off to at most 30 s; after a 3 s outage at a 50 ms
      # poll the wait is about 3.2 s at most.
      wait_until(
        fn -> match?({:ok, %Job{state: :completed}}, Kathikon.Storage.fetch(job.id)) end,
        10_000
      )
    end
  end

  describe "dispatcher results" do
    setup do
      Kathikon.TestSupport.stub_storage_defaults!()
      queue = :"outage_#{System.unique_integer([:positive])}"

      {:ok, dispatcher} =
        Dispatcher.start_link(
          queue: queue,
          config: [concurrency: 1],
          poll_interval: 10,
          storage: @mock
        )

      Process.unlink(dispatcher)
      Mox.allow(@mock, self(), dispatcher)

      on_exit(fn ->
        if Process.alive?(dispatcher) do
          try do
            GenServer.stop(dispatcher, :normal, 1_000)
          catch
            :exit, _ ->
              Process.exit(dispatcher, :kill)
          end
        end
      end)

      %{dispatcher: dispatcher, queue: queue}
    end

    test "a result that cannot be written is kept and written later", %{queue: queue} do
      attach([[:kathikon, :job, :completed], [:kathikon, :storage, :error]])
      test_pid = self()

      work =
        Kathikon.Workers.SuccessWorker
        |> Job.build(%{}, queue: queue)
        |> Map.merge(%{state: :running, available_at: DateTime.utc_now()})

      # The stub runs in the dispatcher, so its process dictionary marks the
      # first poll. Later polls find nothing.
      Mox.stub(@mock, :claim_and_start_available_jobs, fn ^queue, 1, _ ->
        if Process.put(:outage_test_claimed, true), do: {:ok, []}, else: {:ok, [work]}
      end)

      Mox.expect(@mock, :complete_job, fn _id, :ok, _meta ->
        raise DBConnection.ConnectionError, "connection refused (test)"
      end)

      Mox.expect(@mock, :complete_job, fn id, :ok, _meta ->
        send(test_pid, {:written, id})
        {:ok, %{work | state: :completed, attempts: 1}}
      end)

      assert_receive {:telemetry, [:kathikon, :storage, :error], _, %{operation: :job_result}},
                     1_000

      # Other queues may still complete jobs; only this job must stay unfinished.
      job_id = work.id
      refute_received {:telemetry, [:kathikon, :job, :completed], _, %{job_id: ^job_id}}
      assert_receive {:written, ^job_id}, 1_000
      assert_receive {:telemetry, [:kathikon, :job, :completed], _, %{job_id: ^job_id}}, 1_000
    end

    test "a claim that cannot reach storage does not crash the dispatcher", %{
      dispatcher: dispatcher,
      queue: queue
    } do
      attach([[:kathikon, :storage, :error]])

      Mox.stub(@mock, :claim_and_start_available_jobs, fn ^queue, _, _ ->
        raise DBConnection.ConnectionError, "connection refused (test)"
      end)

      assert_receive {:telemetry, [:kathikon, :storage, :error], _, %{operation: :claim}}, 1_000
      assert_receive {:telemetry, [:kathikon, :storage, :error], _, %{operation: :claim}}, 1_000
      assert Process.alive?(dispatcher)
      assert :sys.get_state(dispatcher).failures >= 2
    end
  end

  describe "restarts of Kathikon.Queue" do
    test "bring the configured dispatchers back and keep paused queues paused" do
      queue = :"outage_paused_#{System.unique_integer([:positive])}"
      :ok = QueueControl.pause(queue)
      on_exit(fn -> QueueControl.resume(queue) end)

      configured = Enum.sort(Kathikon.Config.queue_names())
      old_queue_sup = Process.whereis(Kathikon.Queue)
      ref = Process.monitor(old_queue_sup)
      Process.exit(old_queue_sup, :kill)
      assert_receive {:DOWN, ^ref, :process, _, :killed}

      # Other tests may leave a dispatcher registered outside Kathikon.Queue.
      # The property under test is that every configured queue has a dispatcher
      # that is a child of the new supervisor, not that the registry is empty
      # of anything else. Allow longer than the default: on a busy MySQL runner
      # the pool is reconnecting after the killed dispatchers drop their
      # checkouts, and the restart can take more than two seconds.
      wait_until(
        fn -> configured_dispatchers_restarted?(old_queue_sup, configured) end,
        10_000
      )

      assert QueueControl.paused?(queue)
    end
  end

  describe "storage setup at boot" do
    test "try_setup sorts the outcome" do
      assert Runtime.try_setup(fn -> :ok end) == :ok

      error = connection_error()
      assert Runtime.try_setup(fn -> raise error end) == {:retry, error}

      assert {:fatal, %RuntimeError{message: "Kathikon tables are missing."}, [_ | _]} =
               Runtime.try_setup(fn -> raise "Kathikon tables are missing." end)
    end

    test "SetupRetry retries until the setup succeeds, then exits normally" do
      {:ok, attempts} = Agent.start_link(fn -> 0 end)
      error = connection_error()

      setup = fn ->
        case Agent.get_and_update(attempts, &{&1 + 1, &1 + 1}) do
          n when n < 3 -> raise error
          _ -> :ok
        end
      end

      {:ok, sup} = Supervisor.start_link([], strategy: :one_for_one)
      {:ok, pid} = SetupRetry.start_link(setup: setup, supervisor: sup, interval: 5)
      ref = Process.monitor(pid)

      assert_receive {:DOWN, ^ref, :process, ^pid, :normal}, 1_000
      assert Agent.get(attempts, & &1) == 3
      assert Process.alive?(sup)
    end

    test "SetupRetry stops the supervisor when a retry finds an error retrying cannot fix" do
      {:ok, attempts} = Agent.start_link(fn -> 0 end)
      error = connection_error()

      setup = fn ->
        case Agent.get_and_update(attempts, &{&1 + 1, &1 + 1}) do
          1 -> raise error
          _ -> raise "Kathikon tables are missing."
        end
      end

      {:ok, sup} = Supervisor.start_link([], strategy: :one_for_one)
      Process.unlink(sup)
      sup_ref = Process.monitor(sup)
      {:ok, pid} = SetupRetry.start_link(setup: setup, supervisor: sup, interval: 5)
      Process.unlink(pid)

      assert_receive {:DOWN, ^sup_ref, :process, ^sup,
                      {:shutdown, {:storage_setup_failed, %RuntimeError{}}}},
                     1_000
    end
  end
end
