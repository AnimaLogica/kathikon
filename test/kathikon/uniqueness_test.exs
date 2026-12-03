defmodule Kathikon.UniquenessTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Kathikon.{Job, Scheduler, Storage, TestSupport, Unique}
  alias Kathikon.Test.{BackendWithoutInsertJobs, BackendWithoutUnique, EctoSupport}

  # The setup pins retention to one day; this is one second past it.
  @retention_ms :timer.hours(24)
  @past_retention div(@retention_ms, 1000) + 1

  setup do
    TestSupport.ensure_runtime!()
    Kathikon.pause_queue(:default)
    # A paused queue outlives this module unless it is resumed here.
    on_exit(fn -> Kathikon.resume_queue(:default) end)
    Storage.clear_jobs!()

    previous = Application.fetch_env(:kathikon, :retention_period)
    Application.put_env(:kathikon, :retention_period, @retention_ms)

    on_exit(fn ->
      case previous do
        {:ok, value} -> Application.put_env(:kathikon, :retention_period, value)
        :error -> Application.delete_env(:kathikon, :retention_period)
      end
    end)

    :ok
  end

  # Moves a job to another state without going through transitions.
  defp set_state!(job, state) do
    {:ok, _} = Storage.update(%{job | state: state})
    :ok
  end

  # Ages a job's inserted_at by `seconds` in the past.
  defp age!(job, seconds) do
    aged = %{job | inserted_at: DateTime.add(job.inserted_at, -seconds, :second)}
    {:ok, _} = Storage.update(aged)
    :ok
  end

  test "identical args coalesce within the period" do
    args = %{"kind" => "webp", "media_id" => 42}
    unique = [period: 60, criteria: fn job -> job.args end]

    assert {:ok, first} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
    assert {:ok, second} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)

    assert second.id == first.id
    assert length(Storage.all()) == 1
  end

  test "different args insert separately" do
    unique = [period: 60, criteria: fn job -> job.args end]

    assert {:ok, a} =
             Kathikon.insert(Kathikon.Workers.SuccessWorker, %{"media_id" => 1}, unique: unique)

    assert {:ok, b} =
             Kathikon.insert(Kathikon.Workers.SuccessWorker, %{"media_id" => 2}, unique: unique)

    assert a.id != b.id
    assert length(Storage.all()) == 2
  end

  test "worker unique default applies; unique: false disables it" do
    args = %{"kind" => "all", "media_id" => 7}

    assert {:ok, first} = Kathikon.insert(Kathikon.Workers.UniqueMediaWorker, args)
    assert {:ok, second} = Kathikon.insert(Kathikon.Workers.UniqueMediaWorker, args)
    assert second.id == first.id

    assert {:ok, third} =
             Kathikon.insert(Kathikon.Workers.UniqueMediaWorker, args, unique: false)

    assert third.id != first.id
  end

  test "insert-level unique overrides worker default period" do
    args = %{"media_id" => 9}
    unique = [period: 5, criteria: fn job -> job.args end]

    assert {:ok, first} =
             Kathikon.insert(Kathikon.Workers.UniqueMediaWorker, args, unique: unique)

    assert {:ok, second} =
             Kathikon.insert(Kathikon.Workers.UniqueMediaWorker, args, unique: unique)

    assert second.id == first.id
  end

  test "on_conflict: :error returns {:error, :unique}" do
    args = %{"media_id" => 3}
    unique = [period: 60, on_conflict: :error]

    assert {:ok, _} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)

    assert {:error, :unique} =
             Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
  end

  test "a cancelled job does not block a new insert" do
    args = %{"media_id" => 11}
    unique = [period: 60]

    assert {:ok, first} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
    assert {:ok, _} = Kathikon.cancel(first.id)
    assert {:ok, second} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)

    assert second.id != first.id
  end

  test "period expiry allows a second insert" do
    args = %{"media_id" => 13}
    unique = [period: 60]

    assert {:ok, first} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
    :ok = age!(first, 120)

    assert {:ok, second} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
    assert second.id != first.id
  end

  test "coalesce does not emit inserted telemetry" do
    args = %{"media_id" => 15}
    parent = self()
    unique = [period: 60]

    :telemetry.attach(
      "kathikon-unique-test",
      [:kathikon, :job, :inserted],
      fn _event, _meas, meta, _ -> send(parent, {:inserted, meta.job_id}) end,
      nil
    )

    assert {:ok, first} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
    assert_receive {:inserted, id} when id == first.id

    assert {:ok, ^first} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
    refute_receive {:inserted, _}, 50
  after
    :telemetry.detach("kathikon-unique-test")
  end

  describe "coalesce reporting" do
    test "a coalesce emits [:job, :coalesced] once with the existing job" do
      parent = self()
      args = %{"media_id" => 21}
      unique = [period: 60]

      :telemetry.attach(
        "kathikon-coalesced-test",
        [:kathikon, :job, :coalesced],
        fn _event, measurements, meta, _ -> send(parent, {:coalesced, measurements, meta}) end,
        nil
      )

      assert {:ok, first} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
      refute_receive {:coalesced, _, _}, 50

      assert {:ok, ^first} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)

      assert_receive {:coalesced, %{count: 1}, meta}
      assert meta.job_id == first.id
      assert meta.state == :available
      assert meta.submitted_queue == :default
      refute_receive {:coalesced, _, _}, 50
    after
      :telemetry.detach("kathikon-coalesced-test")
    end

    test "coalescing into a completed job logs a warning" do
      args = %{"media_id" => 22}
      unique = [period: 60]

      assert {:ok, first} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
      :ok = set_state!(first, :completed)

      log =
        capture_log(fn ->
          assert {:ok, %{state: :completed}} =
                   Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
        end)

      assert log =~ "coalesced into completed job #{first.id}"
    end

    test "coalescing into a live job logs no warning" do
      args = %{"media_id" => 23}
      unique = [period: 60]

      assert {:ok, _} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)

      log =
        capture_log(fn ->
          assert {:ok, _} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
        end)

      refute log =~ "coalesced into completed job"
    end

    test "insert_many reports the coalesced count" do
      args = %{"kind" => "media", "id" => 24}
      spec = {Kathikon.Workers.SuccessWorker, args, [unique: [period: 5]]}

      assert {:ok, %{inserted: 5, coalesced: 4, ids: ids, errors: []}} =
               Kathikon.insert_many(List.duplicate(spec, 5))

      assert length(Enum.uniq(ids)) == 1
      assert length(Storage.all()) == 1
    end

    test "insert_many counts zero coalesced for distinct specs" do
      specs =
        for n <- 1..3, do: {Kathikon.Workers.SuccessWorker, %{"n" => n}, [unique: [period: 5]]}

      assert {:ok, %{inserted: 3, coalesced: 0}} = Kathikon.insert_many(specs)
    end
  end

  describe "telemetry on every insert path" do
    setup do
      parent = self()
      id = "kathikon-paths-#{System.unique_integer([:positive])}"

      :telemetry.attach_many(
        id,
        [
          [:kathikon, :job, :inserted],
          [:kathikon, :job, :coalesced],
          [:kathikon, :job, :inserted_many],
          [:kathikon, :scheduler, :fired]
        ],
        fn [:kathikon | event], measurements, meta, _ ->
          send(parent, {:telemetry, event, measurements, meta})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(id) end)
      :ok
    end

    test "insert_many chunk events count written rows and coalesced specs" do
      spec = {Kathikon.Workers.SuccessWorker, %{"id" => 701}, [unique: [period: 60]]}

      assert {:ok, %{inserted: 3, coalesced: 2}} = Kathikon.insert_many(List.duplicate(spec, 3))

      assert_receive {:telemetry, [:job, :inserted_many], %{count: 1, coalesced: 2}, %{}}
      refute_received {:telemetry, [:job, :inserted], _, _}
      refute_received {:telemetry, [:job, :coalesced], _, _}
    end

    test "insert_many per_job telemetry emits one event per spec" do
      spec = {Kathikon.Workers.SuccessWorker, %{"id" => 702}, [unique: [period: 60]]}

      assert {:ok, %{ids: [id, id, id]}} =
               Kathikon.insert_many(List.duplicate(spec, 3), telemetry: :per_job)

      assert_receive {:telemetry, [:job, :inserted], %{}, %{job_id: ^id}}

      for _ <- 1..2 do
        assert_receive {:telemetry, [:job, :coalesced], %{count: 1},
                        %{job_id: ^id, submitted_queue: :default}}
      end

      refute_received {:telemetry, [:job, :inserted], _, _}
    end

    test "insert_many pairs results correctly when a spec in the chunk errors" do
      unique = [period: 60, on_conflict: :error]
      dup = {Kathikon.Workers.SuccessWorker, %{"id" => 703}, [unique: unique]}
      other = {Kathikon.Workers.SuccessWorker, %{"id" => 704}, [unique: [period: 60]]}

      assert {:ok, %{inserted: 2, coalesced: 0, errors: [{1, :unique}]}} =
               Kathikon.insert_many([dup, dup, other], telemetry: :per_job)

      assert_receive {:telemetry, [:job, :inserted_many], %{count: 2, coalesced: 0}, %{}}
      refute_received {:telemetry, [:job, :coalesced], _, _}
    end

    test "schedule_once twice with a unique worker coalesces and fires once" do
      args = %{"media_id" => 705}

      assert {:ok, id} =
               Scheduler.BuiltIn.schedule_once(Kathikon.Workers.UniqueMediaWorker, args, in: 3600)

      assert_receive {:telemetry, [:job, :inserted], %{}, %{job_id: ^id}}
      assert_receive {:telemetry, [:scheduler, :fired], %{count: 1}, %{job_id: ^id}}

      assert {:ok, ^id} =
               Scheduler.BuiltIn.schedule_once(Kathikon.Workers.UniqueMediaWorker, args, in: 3600)

      assert_receive {:telemetry, [:job, :coalesced], %{count: 1}, %{job_id: ^id}}
      refute_received {:telemetry, [:scheduler, :fired], _, _}
    end

    test "cron runs that hit a unique duplicate are marked fired without a fired event" do
      now = ~U[2026-06-22 09:00:00Z]
      args = %{"media_id" => 706}

      ids =
        for opts <- [[], [], [unique: [on_conflict: :error]]] do
          {:ok, id} =
            Kathikon.Cron.insert(
              Kathikon.Workers.UniqueMediaWorker,
              args,
              Keyword.merge([cron: "0 9 * * *", queue: :default], opts)
            )

          id
        end

      assert Scheduler.BuiltIn.fire_due_schedules(now) == 1
      assert length(Storage.all()) == 1
      assert_receive {:telemetry, [:scheduler, :fired], _, _}
      refute_received {:telemetry, [:scheduler, :fired], _, _}

      for id <- ids do
        assert {:ok, %{last_fired_at: ^now}} = Kathikon.Cron.fetch(id)
        :ok = Kathikon.Cron.cancel(id)
      end
    end
  end

  describe "states" do
    test "a completed job blocks a duplicate inside the period by default" do
      args = %{"media_id" => 31}
      unique = [period: 60]

      assert {:ok, first} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
      :ok = set_state!(first, :completed)

      assert {:ok, second} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
      assert second.id == first.id
    end

    test "failed and dead jobs do not block a retry by default" do
      for state <- [:failed, :dead] do
        Storage.clear_jobs!()
        args = %{"media_id" => 32}
        unique = [period: 60]

        assert {:ok, first} =
                 Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)

        :ok = set_state!(first, state)

        assert {:ok, second} =
                 Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)

        assert second.id != first.id
      end
    end

    test "an explicit states list replaces the default" do
      args = %{"media_id" => 33}
      unique = [period: 60, states: [:available]]

      assert {:ok, first} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
      :ok = set_state!(first, :completed)

      assert {:ok, second} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
      assert second.id != first.id
    end
  end

  describe "index lifetime" do
    test "the index row survives a completed transition and is removed by delete/1" do
      args = %{"media_id" => 41}
      unique = [period: 60]

      assert {:ok, first} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
      :ok = set_state!(first, :completed)
      assert index_rows_for(first.id) == 1

      :ok = Storage.delete(first.id)
      assert index_rows_for(first.id) == 0
    end

    test "the index row is removed by delete/1 even when the job is still live" do
      args = %{"media_id" => 42}

      assert {:ok, first} =
               Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: [period: 60])

      assert index_rows_for(first.id) == 1
      :ok = Storage.delete(first.id)
      assert index_rows_for(first.id) == 0
    end

    test "a pruner tick clears rows of old failed and dead jobs and keeps the jobs" do
      args = %{"media_id" => 43}
      unique = [period: 60]

      gave_up =
        for state <- [:failed, :dead, :dead] do
          {:ok, job} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
          :ok = give_up!(job, state, 0)
          job
        end

      # All three share one fingerprint; age them past the retention period.
      for job <- gave_up, do: :ok = give_up!(job, job_state(job), @past_retention)

      {:ok, live} =
        Kathikon.insert(Kathikon.Workers.SuccessWorker, %{"media_id" => 44}, unique: unique)

      {:ok, pruner} = Kathikon.Pruner.start_link(name: false, interval: 600_000)
      send(pruner, :tick)
      _ = :sys.get_state(pruner)
      GenServer.stop(pruner)

      for job <- gave_up do
        assert index_rows_for(job.id) == 0
        assert {:ok, _} = Kathikon.fetch(job.id)
      end

      assert index_rows_for(live.id) == 1
    end

    test "clear_unique_index keeps rows of recent failed and dead jobs" do
      {:ok, job} =
        Kathikon.insert(Kathikon.Workers.SuccessWorker, %{"media_id" => 45}, unique: [period: 60])

      :ok = give_up!(job, :dead, 0)

      cutoff = DateTime.add(DateTime.utc_now(), -3600, :second)
      assert Storage.clear_unique_index(cutoff) == 0
      assert index_rows_for(job.id) == 1
    end

    test "an insert drops the row of an old dead job instead of matching it" do
      args = %{"media_id" => 46}
      unique = [period: :infinity, states: [:dead]]

      assert {:ok, first} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
      :ok = give_up!(first, :dead, @past_retention)

      assert {:ok, second} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
      assert second.id != first.id
      assert index_rows_for(first.id) == 0
    end

    test "a recent dead job still blocks when states includes :dead" do
      args = %{"media_id" => 47}
      unique = [period: :infinity, states: [:dead]]

      assert {:ok, first} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
      :ok = give_up!(first, :dead, 0)

      assert {:ok, second} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
      assert second.id == first.id
    end
  end

  # Moves a job to :failed or :dead with failed_at `seconds_ago` in the past.
  defp give_up!(job, state, seconds_ago) do
    {:ok, current} = Storage.fetch(job.id)
    failed_at = DateTime.add(DateTime.utc_now(), -seconds_ago, :second)
    {:ok, _} = Storage.update(%{current | state: state, failed_at: failed_at})
    :ok
  end

  defp job_state(job) do
    {:ok, %{state: state}} = Storage.fetch(job.id)
    state
  end

  @tag :mnesia_only
  test "setup adds the job_id index to a unique table created without it" do
    {:atomic, :ok} = :mnesia.del_table_index(:kathikon_unique, :job_id)

    assert :ok = Storage.Mnesia.setup()

    assert {:atomic, _rows} =
             :mnesia.transaction(fn -> :mnesia.index_read(:kathikon_unique, "none", :job_id) end)
  end

  describe "criteria" do
    test "coalesces jobs that differ only in ignored args" do
      criteria = fn job -> job.args["media_id"] end

      assert {:ok, first} =
               Kathikon.insert(
                 Kathikon.Workers.SuccessWorker,
                 %{"media_id" => 1, "requested_at" => 100},
                 unique: [period: 60, criteria: criteria]
               )

      assert {:ok, second} =
               Kathikon.insert(
                 Kathikon.Workers.SuccessWorker,
                 %{"media_id" => 1, "requested_at" => 200},
                 unique: [period: 60, criteria: criteria]
               )

      assert second.id == first.id
      assert length(Storage.all()) == 1
    end

    test "different return values insert separately" do
      criteria = fn job -> job.args["media_id"] end

      assert {:ok, a} =
               Kathikon.insert(Kathikon.Workers.SuccessWorker, %{"media_id" => 1},
                 unique: [period: 60, criteria: criteria]
               )

      assert {:ok, b} =
               Kathikon.insert(Kathikon.Workers.SuccessWorker, %{"media_id" => 2},
                 unique: [period: 60, criteria: criteria]
               )

      assert a.id != b.id
    end

    test "receives the built job struct" do
      parent = self()

      criteria = fn job ->
        send(parent, {:criteria_called, job})
        job.queue
      end

      assert {:ok, _} =
               Kathikon.insert(Kathikon.Workers.SuccessWorker, %{"x" => 1},
                 queue: :default,
                 priority: 3,
                 unique: [period: 60, criteria: criteria]
               )

      assert_receive {:criteria_called, %Job{queue: :default, priority: 3, args: %{"x" => 1}}}
    end

    test "{module, function} pair works" do
      unique = [period: 60, criteria: {Kathikon.Workers.UniqueByWorker, :unique_key}]

      assert {:ok, first} =
               Kathikon.insert(Kathikon.Workers.SuccessWorker, %{"media_id" => 5, "n" => 1},
                 unique: unique
               )

      assert {:ok, second} =
               Kathikon.insert(Kathikon.Workers.SuccessWorker, %{"media_id" => 5, "n" => 2},
                 unique: unique
               )

      assert second.id == first.id
    end

    test "external capture works as a worker default via use" do
      assert {:ok, first} =
               Kathikon.insert(Kathikon.Workers.UniqueByWorker, %{"media_id" => 7, "n" => 1})

      assert {:ok, second} =
               Kathikon.insert(Kathikon.Workers.UniqueByWorker, %{"media_id" => 7, "n" => 2})

      assert second.id == first.id
    end

    test "anonymous closure works as a worker default via use" do
      # UniqueMediaWorker declares its criteria as an anonymous function in `use`.
      assert {:ok, first} =
               Kathikon.insert(Kathikon.Workers.UniqueMediaWorker, %{"media_id" => 8, "n" => 1})

      assert {:ok, second} =
               Kathikon.insert(Kathikon.Workers.UniqueMediaWorker, %{"media_id" => 8, "n" => 2})

      assert second.id != first.id

      assert {:ok, third} =
               Kathikon.insert(Kathikon.Workers.UniqueMediaWorker, %{"media_id" => 8, "n" => 1})

      assert third.id == first.id
    end

    test "omitted criteria defaults to queue and args" do
      unique = [period: 60]
      args = %{"media_id" => 51}

      assert {:ok, first} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
      assert {:ok, same} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
      assert same.id == first.id

      assert {:ok, other_queue} =
               Kathikon.insert(Kathikon.Workers.SuccessWorker, args,
                 queue: :other,
                 unique: unique
               )

      assert other_queue.id != first.id
    end

    test "the worker module is part of the fingerprint" do
      assert {:ok, a} = Kathikon.insert(Kathikon.Workers.UniqueByWorker, %{"media_id" => 9})

      assert {:ok, b} = Kathikon.insert(Kathikon.Workers.UniqueByOtherWorker, %{"media_id" => 9})

      assert a.id != b.id
    end

    # Locks the fingerprint bytes. If this fails, fingerprints changed: either
    # the encoding in Kathikon.Unique changed, or this OTP release encodes terms
    # differently. Both mean jobs inserted before the change no longer coalesce
    # with jobs inserted after it. Do not update the value without a changelog
    # entry. Verified identical on OTP 27.3, 28.3 and 29.0.
    test "the fingerprint of a fixed job and criteria is stable" do
      # Over 32 keys, so the map is a hash map whose key order is not sorted.
      args = Map.new(1..40, fn i -> {"k#{i}", [i, %{"nested" => i * 2}, {:t, i}]} end)
      job = Job.build(Kathikon.Workers.SuccessWorker, args, queue: :default)
      unique = Unique.normalize!(period: 60)

      assert {:ok, %{fingerprint: fingerprint}} = Unique.prepare(job, unique)
      assert fingerprint == "3373c6a7cc0c82acfdc525f111ef94fd3032822a0878638903627126fcd11752"
    end

    test "a job completed by the dispatcher still blocks a duplicate" do
      queue = :"unique_dispatch_#{System.unique_integer([:positive])}"
      on_exit(fn -> TestSupport.stop_dispatcher(queue) end)
      args = %{"media_id" => 801}
      unique = [period: 60]

      assert {:ok, first} =
               Kathikon.insert(Kathikon.Workers.SuccessWorker, args, queue: queue, unique: unique)

      assert {:ok, _} = TestSupport.await_state(first.id, :completed)

      capture_log(fn ->
        assert {:ok, %{state: :completed} = second} =
                 Kathikon.insert(Kathikon.Workers.SuccessWorker, args,
                   queue: queue,
                   unique: unique
                 )

        assert second.id == first.id
      end)
    end

    test "insert_many coalesces a later chunk into a job written by an earlier chunk" do
      unique = [period: 60]
      a = {Kathikon.Workers.SuccessWorker, %{"id" => 802}, [unique: unique]}
      b = {Kathikon.Workers.SuccessWorker, %{"id" => 803}, [unique: unique]}

      assert {:ok, %{inserted: 3, coalesced: 1, ids: [id_a, id_b, id_a]}} =
               Kathikon.insert_many([a, b, a], chunk_size: 2)

      assert id_a != id_b
      assert length(Storage.all()) == 2
    end

    test "the function runs once per insert" do
      parent = self()

      criteria = fn job ->
        send(parent, :criteria_called)
        job.args
      end

      assert {:ok, _} =
               Kathikon.insert(Kathikon.Workers.SuccessWorker, %{"a" => 1},
                 unique: [period: 60, criteria: criteria]
               )

      assert_receive :criteria_called
      refute_receive :criteria_called, 50
    end

    test "a raising function returns an error and writes no job" do
      criteria = fn _job -> raise "boom" end

      assert {:error, {:unique_key_failed, %RuntimeError{message: "boom"}}} =
               Kathikon.insert(Kathikon.Workers.SuccessWorker, %{"a" => 1},
                 unique: [period: 60, criteria: criteria]
               )

      assert Storage.all() == []
    end

    test "a throwing function returns an error" do
      criteria = fn _job -> throw(:nope) end

      assert {:error, {:unique_key_failed, {:throw, :nope}}} =
               Kathikon.insert(Kathikon.Workers.SuccessWorker, %{"a" => 1},
                 unique: [period: 60, criteria: criteria]
               )
    end

    test "insert_many records the failure at the input index and inserts the rest" do
      criteria = fn job ->
        if job.args["bad"], do: raise("bad spec"), else: job.args["id"]
      end

      unique = [unique: [period: 60, criteria: criteria]]

      specs = [
        {Kathikon.Workers.SuccessWorker, %{"id" => 1}, unique},
        {Kathikon.Workers.SuccessWorker, %{"id" => 2, "bad" => true}, unique},
        {Kathikon.Workers.SuccessWorker, %{"id" => 3}, unique}
      ]

      assert {:ok, %{inserted: 2, errors: [{1, {:unique_key_failed, %RuntimeError{}}}]}} =
               Kathikon.insert_many(specs)

      assert length(Storage.all()) == 2
    end

    test "insert_many with on_error: :abort stops on a failing function" do
      criteria = fn _job -> raise "boom" end

      specs = [
        {Kathikon.Workers.SuccessWorker, %{"id" => 1}, [unique: [period: 60, criteria: criteria]]}
      ]

      assert {:error, {:unique_key_failed, %RuntimeError{}}} =
               Kathikon.insert_many(specs, on_error: :abort)

      assert Storage.all() == []
    end

    test "insert_many coalesces by criteria" do
      unique = [unique: [period: 60, criteria: fn job -> job.args["media_id"] end]]

      specs =
        for n <- 1..4 do
          {Kathikon.Workers.SuccessWorker, %{"media_id" => 1, "n" => n}, unique}
        end

      assert {:ok, %{inserted: 4, coalesced: 3, ids: ids, errors: []}} =
               Kathikon.insert_many(specs)

      assert length(Enum.uniq(ids)) == 1
    end
  end

  describe "timestamp and period" do
    test "timestamp: :scheduled_at keeps a far-future job blocking past the period" do
      unique = [period: 60, timestamp: :scheduled_at]
      args = %{"media_id" => 61}

      assert {:ok, first} =
               Kathikon.insert(Kathikon.Workers.SuccessWorker, args,
                 schedule_in: 604_800,
                 unique: unique
               )

      # 120 seconds after insertion, but the job is still a week from running.
      :ok = age!(first, 120)

      assert {:ok, second} =
               Kathikon.insert(Kathikon.Workers.SuccessWorker, args,
                 schedule_in: 604_800,
                 unique: unique
               )

      assert second.id == first.id
    end

    test "the default timestamp: :inserted_at expires a far-future job after the period" do
      unique = [period: 60]
      args = %{"media_id" => 62}

      assert {:ok, first} =
               Kathikon.insert(Kathikon.Workers.SuccessWorker, args,
                 schedule_in: 604_800,
                 unique: unique
               )

      :ok = age!(first, 120)

      assert {:ok, second} =
               Kathikon.insert(Kathikon.Workers.SuccessWorker, args,
                 schedule_in: 604_800,
                 unique: unique
               )

      assert second.id != first.id
    end

    test "timestamp: :scheduled_at anchors on scheduled_at for immediate jobs" do
      unique = [period: 60, timestamp: :scheduled_at]
      args = %{"media_id" => 63}

      assert {:ok, first} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)

      # Immediate jobs carry scheduled_at = insert time, so aging only inserted_at
      # does not expire them under :scheduled_at.
      assert {:ok, same} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
      assert same.id == first.id

      aged = %{
        first
        | inserted_at: DateTime.add(first.inserted_at, -120, :second),
          scheduled_at: DateTime.add(first.scheduled_at, -120, :second)
      }

      {:ok, _} = Storage.update(aged)

      assert {:ok, second} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
      assert second.id != first.id
    end

    test "conflict? falls back to inserted_at when scheduled_at is nil" do
      now = DateTime.utc_now()

      unique = %{
        period: 60,
        timestamp: :scheduled_at,
        states: [:available],
        on_conflict: :coalesce
      }

      recent = %Job{
        id: "a",
        queue: :default,
        worker: Kathikon.Workers.SuccessWorker,
        args: %{},
        state: :available,
        inserted_at: now,
        scheduled_at: nil
      }

      stale = %{recent | inserted_at: DateTime.add(now, -120, :second)}

      assert Unique.conflict?(recent, unique, now)
      refute Unique.conflict?(stale, unique, now)
      refute Unique.conflict?(%{recent | inserted_at: nil}, unique, now)
    end

    test "period: :infinity blocks for as long as the job is live" do
      unique = [period: :infinity]
      args = %{"media_id" => 64}

      assert {:ok, first} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
      :ok = age!(first, 10 * 24 * 60 * 60)

      assert {:ok, second} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
      assert second.id == first.id
    end
  end

  describe "scheduler path" do
    test "schedule_once honours the worker's unique default" do
      args = %{"media_id" => 71}

      assert {:ok, first_id} =
               Scheduler.BuiltIn.schedule_once(Kathikon.Workers.UniqueMediaWorker, args, in: 3600)

      assert {:ok, second_id} =
               Scheduler.BuiltIn.schedule_once(Kathikon.Workers.UniqueMediaWorker, args, in: 3600)

      assert second_id == first_id
      assert length(Storage.all()) == 1
    end

    test "schedule_once with unique: false inserts a second job" do
      args = %{"media_id" => 72}

      assert {:ok, first_id} =
               Scheduler.BuiltIn.schedule_once(Kathikon.Workers.UniqueMediaWorker, args,
                 in: 3600,
                 unique: false
               )

      assert {:ok, second_id} =
               Scheduler.BuiltIn.schedule_once(Kathikon.Workers.UniqueMediaWorker, args,
                 in: 3600,
                 unique: false
               )

      assert second_id != first_id
    end
  end

  describe "option validation" do
    test ":keys raises because it was removed" do
      assert_raise ArgumentError, ~r/unique :keys was removed; use criteria: instead/, fn ->
        Kathikon.insert(Kathikon.Workers.SuccessWorker, %{}, unique: [period: 60, keys: [:args]])
      end
    end

    test ":by raises because it was removed" do
      assert_raise ArgumentError, ~r/unique :by was removed; use criteria: instead/, fn ->
        Kathikon.insert(Kathikon.Workers.SuccessWorker, %{},
          unique: [period: 60, by: fn _ -> 1 end]
        )
      end
    end

    test "a criteria function of the wrong arity raises" do
      assert_raise ArgumentError, ~r/unique :criteria must be/, fn ->
        Kathikon.insert(Kathikon.Workers.SuccessWorker, %{},
          unique: [period: 60, criteria: fn _a, _b -> 1 end]
        )
      end
    end

    test "a non-function criteria raises" do
      assert_raise ArgumentError, ~r/unique :criteria must be/, fn ->
        Kathikon.insert(Kathikon.Workers.SuccessWorker, %{},
          unique: [period: 60, criteria: "nope"]
        )
      end
    end

    test "an invalid period raises" do
      assert_raise ArgumentError,
                   ~r/unique :period must be a positive integer or :infinity/,
                   fn ->
                     Kathikon.insert(Kathikon.Workers.SuccessWorker, %{}, unique: [period: 0])
                   end
    end

    test "an invalid timestamp raises" do
      assert_raise ArgumentError, ~r/unique :timestamp must be/, fn ->
        Kathikon.insert(Kathikon.Workers.SuccessWorker, %{},
          unique: [period: 60, timestamp: :created_at]
        )
      end
    end

    test "an empty list or a non-list states value raises" do
      assert_raise ArgumentError, ~r/unique :states must be/, fn ->
        Kathikon.insert(Kathikon.Workers.SuccessWorker, %{}, unique: [period: 60, states: []])
      end

      assert_raise ArgumentError, ~r/unique :states must be/, fn ->
        Kathikon.insert(Kathikon.Workers.SuccessWorker, %{}, unique: [period: 60, states: :all])
      end
    end

    test "a states list with an unknown state raises" do
      assert_raise ArgumentError, ~r/unique :states contains unknown states \[:complete\]/, fn ->
        Kathikon.insert(Kathikon.Workers.SuccessWorker, %{},
          unique: [period: 60, states: [:available, :complete]]
        )
      end
    end

    test "an unknown option key raises" do
      assert_raise ArgumentError, ~r/unknown unique options \[:perod\]/, fn ->
        Kathikon.insert(Kathikon.Workers.SuccessWorker, %{}, unique: [period: 60, perod: 5])
      end
    end

    test "unique: true raises" do
      assert_raise ArgumentError, ~r/unique must be a keyword list or false, got: true/, fn ->
        Kathikon.insert(Kathikon.Workers.SuccessWorker, %{}, unique: true)
      end
    end

    test "a missing period raises" do
      assert_raise ArgumentError, ~r/unique :period is required/, fn ->
        Kathikon.insert(Kathikon.Workers.SuccessWorker, %{}, unique: [criteria: & &1.args])
      end
    end

    test "a worker declared with unique: true raises on insert" do
      assert_raise ArgumentError, ~r/unique must be a keyword list or false, got: true/, fn ->
        Kathikon.insert(Kathikon.Workers.UniqueTrueWorker, %{})
      end

      assert_raise ArgumentError, ~r/unique must be a keyword list or false, got: true/, fn ->
        Kathikon.insert(Kathikon.Workers.UniqueTrueWorker, %{}, unique: [period: 5])
      end
    end

    test "unique: nil uses the worker default" do
      args = %{"media_id" => 501}

      assert {:ok, first} = Kathikon.insert(Kathikon.Workers.UniqueMediaWorker, args, unique: nil)

      assert {:ok, second} =
               Kathikon.insert(Kathikon.Workers.UniqueMediaWorker, args, unique: nil)

      assert second.id == first.id
    end
  end

  describe "insert-level unique merges over the worker default" do
    test "a partial override keeps the worker's criteria" do
      # UniqueByWorker hashes only media_id; the override changes the period.
      assert {:ok, first} =
               Kathikon.insert(Kathikon.Workers.UniqueByWorker, %{"media_id" => 1, "n" => 1},
                 unique: [period: 5]
               )

      assert {:ok, second} =
               Kathikon.insert(Kathikon.Workers.UniqueByWorker, %{"media_id" => 1, "n" => 2},
                 unique: [period: 5]
               )

      assert second.id == first.id
    end

    test "an explicit criteria replaces the worker's criteria" do
      unique = [period: 5, criteria: &Unique.default_criteria/1]

      assert {:ok, first} =
               Kathikon.insert(Kathikon.Workers.UniqueByWorker, %{"media_id" => 1, "n" => 1},
                 unique: unique
               )

      assert {:ok, second} =
               Kathikon.insert(Kathikon.Workers.UniqueByWorker, %{"media_id" => 1, "n" => 2},
                 unique: unique
               )

      assert second.id != first.id
    end

    test "a worker with unique: false accepts an insert-level list" do
      args = %{"n" => 1}

      assert {:ok, a} =
               Kathikon.insert(Kathikon.Workers.UniqueDisabledWorker, args, unique: [period: 60])

      assert {:ok, b} =
               Kathikon.insert(Kathikon.Workers.UniqueDisabledWorker, args, unique: [period: 60])

      assert b.id == a.id
    end

    test "a worker with unique: false still needs an insert-level period" do
      assert_raise ArgumentError, ~r/unique :period is required/, fn ->
        Kathikon.insert(Kathikon.Workers.UniqueDisabledWorker, %{},
          unique: [states: [:available]]
        )
      end
    end
  end

  describe "rerun/2 and retry_dead/2 with a unique worker" do
    test "rerun of a completed job inserts a new job and records it in history" do
      args = %{"media_id" => 601}
      assert {:ok, original} = Kathikon.insert(Kathikon.Workers.UniqueMediaWorker, args)
      :ok = set_state!(original, :completed)

      assert {:ok, rerun} = Kathikon.rerun(original.id)
      assert rerun.id != original.id
      assert rerun.rerun_of == original.id
      assert length(Storage.all()) == 2

      {:ok, events} = Kathikon.history(original.id)
      event = Enum.find(events, &(&1.event == :rerun_requested))
      assert event.metadata.rerun_job_id == rerun.id
    end

    test "rerun carries over priority and max_attempts unless overridden" do
      assert {:ok, original} =
               Kathikon.insert(Kathikon.Workers.SuccessWorker, %{},
                 priority: 7,
                 max_attempts: 3
               )

      assert {:ok, %{priority: 7, max_attempts: 3}} = Kathikon.rerun(original.id)
      assert {:ok, %{priority: 1, max_attempts: 3}} = Kathikon.rerun(original.id, priority: 1)
    end

    test "an explicit unique: that coalesces into the original returns {:error, :coalesced}" do
      args = %{"media_id" => 602}
      assert {:ok, original} = Kathikon.insert(Kathikon.Workers.UniqueMediaWorker, args)

      assert {:error, :coalesced} = Kathikon.rerun(original.id, unique: nil)
      assert length(Storage.all()) == 1

      {:ok, events} = Kathikon.history(original.id)
      refute Enum.any?(events, &(&1.event == :rerun_requested))
    end

    test "retry_dead of a dead job blocked by states: [:dead] inserts a new job" do
      args = %{"media_id" => 603}
      unique = [states: [:dead]]

      assert {:ok, original} =
               Kathikon.insert(Kathikon.Workers.UniqueMediaWorker, args, unique: unique)

      :ok = set_state!(original, :dead)

      assert {:ok, rerun} = Kathikon.retry_dead(original.id)
      assert rerun.id != original.id
      assert length(Storage.all()) == 2
    end
  end

  describe "insert_many with invalid specs" do
    test "invalid specs, unique options and schedule_at become per-index errors" do
      specs = [
        {Kathikon.Workers.SuccessWorker, %{"n" => 1}},
        {Kathikon.Workers.SuccessWorker, %{"n" => 2}, [unique: true]},
        :not_a_spec,
        {Kathikon.Workers.SuccessWorker, %{"n" => 3}, [schedule_at: "tomorrow"]},
        {Kathikon.Workers.SuccessWorker, %{"n" => 4}, [unique: [period: 60, typo: 1]]}
      ]

      assert {:ok, %{inserted: 1, errors: errors}} = Kathikon.insert_many(specs)

      assert [
               {1, {:invalid_unique, "unique must be a keyword list or false" <> _}},
               {2, {:invalid_spec, :not_a_spec}},
               {3, {:invalid_schedule_at, {:not_a_datetime, "tomorrow"}}},
               {4, {:invalid_unique, "unknown unique options" <> _}}
             ] = errors

      assert length(Storage.all()) == 1
    end

    test "with chunk_size: 1 a later invalid spec does not lose earlier jobs" do
      specs = [
        {Kathikon.Workers.SuccessWorker, %{"n" => 1}},
        {Kathikon.Workers.SuccessWorker, %{"n" => 2}, [unique: true]},
        {Kathikon.Workers.SuccessWorker, %{"n" => 3}}
      ]

      assert {:ok, %{inserted: 2, errors: [{1, {:invalid_unique, _}}]}} =
               Kathikon.insert_many(specs, chunk_size: 1)

      assert length(Storage.all()) == 2
    end

    test "on_error: :abort returns the first invalid spec as the error" do
      specs = [
        {Kathikon.Workers.SuccessWorker, %{"n" => 1}, [unique: true]},
        {Kathikon.Workers.SuccessWorker, %{"n" => 2}}
      ]

      assert {:error, {:invalid_unique, _}} = Kathikon.insert_many(specs, on_error: :abort)
      assert Storage.all() == []
    end
  end

  test "concurrent inserts of the same args coalesce to one job" do
    args = %{"kind" => "media", "id" => 99}
    unique = [period: 60]

    ids =
      1..50
      |> Task.async_stream(
        fn _ ->
          {:ok, job} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
          job.id
        end,
        max_concurrency: 50,
        timeout: 15_000
      )
      |> Enum.map(fn {:ok, id} -> id end)

    assert length(Enum.uniq(ids)) == 1
    assert length(Storage.all()) == 1
  end

  describe "regression coverage for uniqueness edge paths" do
    @tag :mnesia_only
    test "a stale index row whose job is gone is dropped on the next insert" do
      args = %{"media_id" => 81}
      unique = [period: 60]

      assert {:ok, first} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)

      # Remove the job row but leave its index row behind.
      {:atomic, :ok} = :mnesia.transaction(fn -> :mnesia.delete({:kathikon_jobs, first.id}) end)
      assert index_rows_for(first.id) == 1

      assert {:ok, second} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)
      assert second.id != first.id
      assert index_rows_for(first.id) == 0
    end

    test "insert_many with on_error: :abort returns {:error, :unique} on a conflict with on_conflict: :error" do
      args = %{"media_id" => 82}
      unique = [period: 60, on_conflict: :error]

      assert {:ok, _} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: unique)

      assert {:error, :unique} =
               Kathikon.insert_many([{Kathikon.Workers.SuccessWorker, args, [unique: unique]}],
                 on_error: :abort
               )

      assert length(Storage.all()) == 1
    end

    test "an invalid on_conflict raises" do
      assert_raise ArgumentError, ~r/unique :on_conflict must be :coalesce or :error/, fn ->
        Kathikon.insert(Kathikon.Workers.SuccessWorker, %{},
          unique: [period: 60, on_conflict: :ignore]
        )
      end
    end

    test "a worker declared with unique: false never coalesces" do
      args = %{"n" => 1}

      assert {:ok, a} = Kathikon.insert(Kathikon.Workers.UniqueDisabledWorker, args)
      assert {:ok, b} = Kathikon.insert(Kathikon.Workers.UniqueDisabledWorker, args)
      assert a.id != b.id
    end

    test "insert_many reports errors for a chunk where every spec fails" do
      criteria = fn _job -> raise "boom" end

      specs =
        for n <- 1..2 do
          {Kathikon.Workers.SuccessWorker, %{"n" => n},
           [unique: [period: 60, criteria: criteria]]}
        end

      assert {:ok,
              %{
                inserted: 0,
                coalesced: 0,
                ids: [],
                errors: [{0, {:unique_key_failed, _}}, {1, {:unique_key_failed, _}}]
              }} = Kathikon.insert_many(specs)

      assert Storage.all() == []
    end

    test "an explicit id that is already taken returns already_exists" do
      criteria = fn job -> job.args["n"] end

      assert {:ok, first} =
               Kathikon.insert(Kathikon.Workers.SuccessWorker, %{"n" => 1},
                 id: "dup-id-1",
                 unique: [period: 60, criteria: criteria]
               )

      assert first.id == "dup-id-1"

      # Different criteria value, so no conflict; the id is what collides.
      assert {:error, {:already_exists, "dup-id-1"}} =
               Kathikon.insert(Kathikon.Workers.SuccessWorker, %{"n" => 2},
                 id: "dup-id-1",
                 unique: [period: 60, criteria: criteria]
               )
    end

    @tag :mnesia_only
    test "a backend without insert_unique/2 refuses a unique insert" do
      args = %{"media_id" => 90}

      Storage.with_backend(BackendWithoutUnique, fn ->
        assert {:error, :unique_not_supported} =
                 Kathikon.insert(Kathikon.Workers.SuccessWorker, args, unique: [period: 60])

        assert {:ok, _} = Kathikon.insert(Kathikon.Workers.SuccessWorker, args)
      end)

      assert length(Storage.all()) == 1
    end

    @tag :mnesia_only
    test "the insert_jobs fallback writes plain jobs when every unique entry is false" do
      specs = for n <- 1..3, do: {Kathikon.Workers.SuccessWorker, %{"n" => n}}

      Storage.with_backend(BackendWithoutUnique, fn ->
        assert {:ok, %{inserted: 3, errors: []}} = Kathikon.insert_many(specs)
      end)

      assert length(Storage.all()) == 3
    end

    @tag :mnesia_only
    test "the insert_jobs fallback returns per-index errors only for unique entries" do
      specs = [
        {Kathikon.Workers.SuccessWorker, %{"n" => 1}},
        {Kathikon.Workers.SuccessWorker, %{"n" => 2}, [unique: [period: 60]]},
        {Kathikon.Workers.SuccessWorker, %{"n" => 3}}
      ]

      Storage.with_backend(BackendWithoutUnique, fn ->
        assert {:ok, %{inserted: 2, coalesced: 0, errors: [{1, :unique_not_supported}]}} =
                 Kathikon.insert_many(specs)
      end)

      assert length(Storage.all()) == 2
    end

    @tag :mnesia_only
    test "the insert_jobs fallback uses insert_unique/2 when the backend has it" do
      spec = {Kathikon.Workers.SuccessWorker, %{"n" => 1}, [unique: [period: 60]]}

      Storage.with_backend(BackendWithoutInsertJobs, fn ->
        assert {:ok, %{inserted: 2, coalesced: 1, ids: [id, id]}} =
                 Kathikon.insert_many([spec, spec])
      end)

      assert length(Storage.all()) == 1
    end

    test "schedule_once without at or in inserts an immediately available job" do
      assert {:ok, id} =
               Scheduler.BuiltIn.schedule_once(Kathikon.Workers.SuccessWorker, %{"n" => 1}, [])

      assert {:ok, %{state: :available}} = Kathikon.status(id)
    end
  end

  # Number of rows in the :kathikon_unique index that point at `job_id`.
  # How many uniqueness entries the backend holds for a job: index rows on Mnesia,
  # the fingerprint column of the job row (0 or 1) on Ecto.
  defp index_rows_for(job_id) do
    if Storage.backend() == Kathikon.Storage.Ecto,
      do: ecto_fingerprint_count(job_id),
      else: mnesia_index_rows(job_id)
  end

  defp mnesia_index_rows(job_id) do
    {:atomic, rows} =
      :mnesia.transaction(fn -> :mnesia.index_read(:kathikon_unique, job_id, :job_id) end)

    length(rows)
  end

  defp ecto_fingerprint_count(job_id) do
    sql = "SELECT count(unique_fingerprint) FROM kathikon_jobs WHERE id = $1"
    %{rows: [[count]]} = EctoSupport.query!(sql, [job_id])
    count
  end
end
