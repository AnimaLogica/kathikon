defmodule Kathikon.Doctests.SchedulingEnv do
  @moduledoc false

  import ExUnit.Callbacks, only: [on_exit: 1]

  @keys [:timezone, :dispatch, :scheduler, :quantum_available, :quantum_scheduler]

  # Doc examples change application env to show options. Put it back after each test.
  def snapshot_env! do
    saved = for key <- @keys, do: {key, Application.fetch_env(:kathikon, key)}

    on_exit(fn ->
      Enum.each(saved, fn
        {key, {:ok, value}} -> Application.put_env(:kathikon, key, value)
        {key, :error} -> Application.delete_env(:kathikon, key)
      end)
    end)
  end

  # Sends `{tag, event, measurements, metadata}` to the calling test for each event.
  def attach!(events, tag) do
    handler = "scheduling-doc-#{tag}-#{System.unique_integer([:positive])}"
    :ok = :telemetry.attach_many(handler, events, &__MODULE__.forward/4, %{pid: self(), tag: tag})
    on_exit(fn -> :telemetry.detach(handler) end)
  end

  @doc false
  def forward(event, measurements, metadata, %{pid: pid, tag: tag}),
    do: send(pid, {tag, event, measurements, metadata})

  # Returns the source of the indented top-level modules in a moduledoc.
  def fenced_modules(module) do
    {:docs_v1, _, _, _, %{"en" => doc}, _, _} = Code.fetch_docs(module)

    ~r/^    defmodule .*?^    end$/ms
    |> Regex.scan(doc)
    |> Enum.map_join("\n\n", fn [block] ->
      block |> String.split("\n") |> Enum.map_join("\n", &String.replace_prefix(&1, "    ", ""))
    end)
  end

  def compile_fenced!(module) do
    source = fenced_modules(module)

    warnings =
      ExUnit.CaptureIO.capture_io(:stderr, fn ->
        modules = Code.compile_string(source)
        send(self(), {:compiled, Enum.map(modules, &elem(&1, 0))})
      end)

    receive do
      {:compiled, modules} ->
        on_exit(fn ->
          Enum.each(modules, fn mod ->
            :code.purge(mod)
            :code.delete(mod)
          end)
        end)

        {modules, warnings}
    end
  end
end

defmodule Kathikon.Doctests.SchedulingTest do
  use Kathikon.DocCase

  alias Kathikon.Doctests.SchedulingEnv
  alias Kathikon.Scheduler.BuiltIn
  alias Kathikon.TestSupport

  doctest Kathikon.Scheduler
  doctest Kathikon.Scheduler.BuiltIn
  doctest Kathikon.Cron
  doctest Kathikon.Cron.Expression
  doctest Kathikon.Timezone
  doctest Kathikon.QueueControl

  setup do
    SchedulingEnv.snapshot_env!()
    :ok
  end

  describe "Kathikon.Scheduler.Behaviour example adapter" do
    test "compiles without warnings and works through the facade" do
      {_modules, warnings} = SchedulingEnv.compile_fenced!(Kathikon.Scheduler.Behaviour)
      assert warnings == ""

      scheduler = Module.concat(MyApp, MemoryScheduler)
      start_supervised!(scheduler)
      Application.put_env(:kathikon, :scheduler, scheduler)

      assert {:ok, job_id} = Kathikon.Scheduler.schedule(MyApp.EmailWorker, %{}, in: 60)
      assert {:ok, %{state: :scheduled}} = Kathikon.fetch(job_id)

      assert {:ok, id} =
               Kathikon.Cron.insert(MyApp.DigestWorker, %{"a" => 1},
                 cron: "0 9 * * *",
                 queue: :priority
               )

      assert {:error, :invalid_cron} = Kathikon.Cron.insert(MyApp.DigestWorker, %{}, cron: "x")
      assert {:ok, %{cron: "0 9 * * *", last_fired_at: nil}} = Kathikon.Cron.fetch(id)
      assert {:error, :not_found} = Kathikon.Cron.fetch("missing")

      assert 0 == scheduler.fire_due(~U[2026-01-05 08:59:50Z])
      assert 1 == scheduler.fire_due(~U[2026-01-05 09:00:10Z])
      assert 0 == scheduler.fire_due(~U[2026-01-05 09:00:40Z])

      assert [%{worker: MyApp.DigestWorker, queue: :priority, args: %{"a" => 1}}] =
               Enum.filter(Kathikon.Storage.all(), &(&1.worker == MyApp.DigestWorker))

      assert {:ok, %{cron: "30 9 * * *", last_fired_at: nil}} =
               Kathikon.Cron.update(id, cron: "30 9 * * *")

      assert {:error, :invalid_cron} = Kathikon.Cron.update(id, cron: "x")
      assert {:error, :not_found} = Kathikon.Cron.update("missing", cron: "30 9 * * *")
      assert {:ok, [%{id: ^id}]} = Kathikon.Cron.list()
      assert :ok = Kathikon.Cron.cancel(id)
      assert {:ok, []} = Kathikon.Cron.list()
    end
  end

  describe "Kathikon.Scheduler.Quantum.Scheduler example wrapper" do
    test "compiles without warnings and works against a real Quantum scheduler" do
      {:ok, _} = Application.ensure_all_started(:quantum)
      {_modules, warnings} = SchedulingEnv.compile_fenced!(Kathikon.Scheduler.Quantum.Scheduler)
      assert warnings == ""

      cron_scheduler = Module.concat(MyApp, Cron)
      start_supervised!(cron_scheduler)
      Application.put_env(:kathikon, :scheduler, Kathikon.Scheduler.Quantum)
      Application.put_env(:kathikon, :quantum_scheduler, Module.concat(MyApp, KathikonScheduler))
      Application.delete_env(:kathikon, :quantum_available)

      assert {:ok, :digest} =
               Kathikon.Scheduler.schedule(MyApp.DigestWorker, %{"a" => 1},
                 cron: "@daily",
                 name: :digest,
                 queue: :priority,
                 priority: 3
               )

      assert {:ok, name} =
               Kathikon.Scheduler.schedule(MyApp.DigestWorker, %{}, cron: "0 9 * * *")

      assert is_binary(name)
      name_atom = String.to_atom(name)

      assert {:ok, %{id: :digest, cron: %Crontab.CronExpression{}, state: :active}} =
               Kathikon.Scheduler.fetch_schedule(:digest)

      assert {:ok, %{id: ^name_atom, cron: %Crontab.CronExpression{hour: [9]}}} =
               Kathikon.Scheduler.fetch_schedule(name)

      assert {:ok, %{cron: %Crontab.CronExpression{hour: [10]}}} =
               Kathikon.Scheduler.update_schedule(name, cron: "0 10 * * *")

      assert {:ok, %{cron: %Crontab.CronExpression{hour: [10]}}} =
               Kathikon.Scheduler.fetch_schedule(name)

      assert {:ok, schedules} = Kathikon.Scheduler.list_schedules()
      assert [:digest, name_atom] -- Enum.map(schedules, & &1.id) == []
      assert Enum.all?(schedules, &Map.has_key?(&1, :schedule))

      cron_scheduler.run_job(:digest)
      assert eventually(fn -> Enum.filter(Kathikon.Storage.all(), &(&1.queue == :priority)) end)
      [job] = Enum.filter(Kathikon.Storage.all(), &(&1.queue == :priority))
      assert {job.worker, job.args, job.priority} == {MyApp.DigestWorker, %{"a" => 1}, 3}

      assert :ok = Kathikon.Scheduler.cancel_schedule(:digest)
      assert {:error, :not_found} = Kathikon.Scheduler.fetch_schedule(:digest)
      assert :ok = Kathikon.Scheduler.cancel_schedule(name)
    end

    defp eventually(fun, attempts \\ 50) do
      case fun.() do
        [] when attempts > 0 ->
          Process.sleep(20)
          eventually(fun, attempts - 1)

        result ->
          result != []
      end
    end
  end

  describe "built-in cron firing" do
    test "fires a due schedule once per minute with its stored options" do
      {:ok, id} =
        Kathikon.Cron.insert(MyApp.DigestWorker, %{"a" => 1},
          cron: "30 9 * * *",
          queue: :priority,
          priority: 5
        )

      assert 0 == BuiltIn.fire_due_schedules(~U[2026-01-05 09:29:59Z])
      assert 1 == BuiltIn.fire_due_schedules(~U[2026-01-05 09:30:05Z])
      assert 0 == BuiltIn.fire_due_schedules(~U[2026-01-05 09:30:40Z])

      assert [job] = Kathikon.Storage.all()

      assert {job.worker, job.queue, job.priority, job.args} ==
               {MyApp.DigestWorker, :priority, 5, %{"a" => 1}}

      assert {:ok, %{last_fired_at: %DateTime{}}} = Kathikon.Cron.fetch(id)
      assert 1 == BuiltIn.fire_due_schedules(~U[2026-01-06 09:30:05Z])
    end

    test "changing :cron resets last_fired_at so the new expression can fire at once" do
      {:ok, id} = Kathikon.Cron.insert(MyApp.DigestWorker, %{}, cron: "30 9 * * *")
      assert 1 == BuiltIn.fire_due_schedules(~U[2026-01-05 09:30:05Z])

      assert {:ok, %{last_fired_at: nil}} = Kathikon.Cron.update(id, cron: "* * * * *")
      assert 1 == BuiltIn.fire_due_schedules(~U[2026-01-05 09:30:20Z])
    end

    test "update merges job options and ignores nil values" do
      {:ok, id} = Kathikon.Cron.insert(MyApp.DigestWorker, %{}, cron: "@daily", priority: 1)

      assert {:ok, %{opts: opts, queue: :default, cron: "@daily"}} =
               Kathikon.Cron.update(id, priority: 2, max_attempts: 4, queue: nil)

      assert Enum.sort(opts) == [max_attempts: 4, priority: 2]
    end

    test "the tick process fires schedules and emits telemetry" do
      SchedulingEnv.attach!([[:kathikon, :scheduler, :cron_tick]], :cron_tick)

      {:ok, _id} = Kathikon.Cron.insert(MyApp.DigestWorker, %{}, cron: "* * * * *")
      start_supervised!({Kathikon.Scheduler.BuiltIn.Tick, name: false, interval: 20})

      assert_receive {:cron_tick, [:kathikon, :scheduler, :cron_tick], %{fired: 1}, %{}}, 10_000
      assert [_job] = Kathikon.Storage.all()
    end

    test "daylight saving behavior documented in Kathikon.Cron.Expression" do
      alias Kathikon.Cron.Expression

      Application.put_env(:kathikon, :timezone, "America/New_York")

      # Clocks go back on 2026-11-01: 01:30 happens twice and fires twice.
      first = ~U[2026-11-01 05:30:30Z]
      second = ~U[2026-11-01 06:30:30Z]
      assert Expression.due?("30 1 * * *", nil, first)
      assert Expression.due?("30 1 * * *", first, second)
      refute Expression.due?("30 1 * * *", second, DateTime.add(second, 10))

      # Clocks go forward on 2026-03-08: 02:30 does not exist and never fires.
      start = ~U[2026-03-08 00:00:00Z]
      minutes = for offset <- 0..1439, do: DateTime.add(start, offset * 60)
      refute Enum.any?(minutes, &Expression.due?("30 2 * * *", nil, &1))
      assert Enum.any?(minutes, &Expression.due?("30 3 * * *", nil, &1))
    end

    test "expression syntax limits documented in Kathikon.Cron.Expression" do
      alias Kathikon.Cron.Expression

      assert {:ok, {9, 9, :any, :any, :any}} = Expression.parse("09 +9 * * *")
      assert {:ok, {0, 0, :any, :any, 0}} = Expression.parse("@WEEKLY")
      assert {:ok, {0, 0, :any, :any, 0}} = Expression.parse("  @Weekly\n")

      for bad <- [
            "",
            "* * * *",
            "* * * * * *",
            "0 0 0 * *",
            "0 0 * 13 *",
            "0 24 * * *",
            "-1 * * * *"
          ] do
        assert {:error, :invalid_cron} = Expression.parse(bad), bad
      end

      for unsupported <- [
            "*/5 * * * *",
            "1-5 * * * *",
            "1,2 * * * *",
            "0 0 * JAN *",
            "0 0 * * MON",
            "@reboot"
          ] do
        refute Expression.valid?(unsupported), unsupported
      end

      # Day of month and day of week must both match.
      saturday_the_28th = ~U[2026-11-28 12:00:00Z]
      assert Expression.due?("0 12 28 11 6", nil, saturday_the_28th)
      refute Expression.due?("0 12 1 11 6", nil, saturday_the_28th)
      refute Expression.due?("0 12 28 11 0", nil, saturday_the_28th)

      assert_raise FunctionClauseError, fn -> Expression.parse(Function.identity(nil)) end
    end

    test "to_utc raises CaseClauseError for a naive time when the zone is unknown" do
      Application.put_env(:kathikon, :timezone, "Not/AZone")
      assert_raise CaseClauseError, fn -> Kathikon.Timezone.to_utc(~N[2026-12-25 09:00:00]) end
      assert_raise ArgumentError, fn -> Kathikon.Timezone.local_now() end
    end

    test "scheduler errors documented for Kathikon.Scheduler.schedule/3" do
      Application.put_env(:kathikon, :timezone, "America/New_York")

      assert {:error, {:invalid_schedule_at, :ambiguous_local_time}} =
               Kathikon.Scheduler.schedule(MyApp.EmailWorker, %{}, at: ~N[2026-03-08 02:30:00])

      assert_raise FunctionClauseError, fn ->
        Kathikon.Scheduler.schedule(MyApp.EmailWorker, Function.identity([]), in: 1)
      end

      assert_raise FunctionClauseError, fn ->
        Kathikon.Scheduler.schedule(MyApp.EmailWorker, %{}, cron: :daily)
      end

      assert_raise KeyError, fn ->
        BuiltIn.schedule_recurring(MyApp.EmailWorker, %{}, queue: :default)
      end

      assert {:ok, id} =
               Kathikon.Scheduler.schedule(MyApp.EmailWorker, %{}, at: ~U[2020-01-01 00:00:00Z])

      assert {:ok, %{state: :available}} = Kathikon.fetch(id)

      # `:at` wins over `:in`.
      assert {:ok, id} =
               Kathikon.Scheduler.schedule(MyApp.EmailWorker, %{},
                 at: ~U[2020-01-01 00:00:00Z],
                 in: 3600
               )

      assert {:ok, %{state: :available}} = Kathikon.fetch(id)
    end
  end

  describe "Kathikon.Scheduler.Promoter" do
    test "promotes due scheduled jobs and emits a tick event" do
      SchedulingEnv.attach!([[:kathikon, :scheduler, :tick]], :promoted)

      {:ok, job} = Kathikon.insert(MyApp.EmailWorker, %{}, schedule_in: 1)
      assert job.state == :scheduled

      assert_receive {:promoted, [:kathikon, :scheduler, :tick], %{promoted: 1}, %{}}, 10_000
      assert {:ok, %{state: :available}} = Kathikon.fetch(job.id)
    end
  end

  describe "Kathikon.Dispatcher outcomes" do
    setup do
      Kathikon.resume_queue(:integration)
      :ok
    end

    defp run_outcome(outcome, opts \\ []) do
      opts = Keyword.merge([queue: :integration], opts)
      {:ok, job} = Kathikon.insert(MyApp.OutcomeWorker, %{"outcome" => outcome}, opts)

      {:ok, finished} =
        TestSupport.await_job(job.id, &(&1.state not in [:available, :claimed, :running]), 15_000)

      finished
    end

    test ":ok and {:ok, value} complete the job" do
      assert %{state: :completed, result: :ok} = run_outcome("ok")
      assert %{state: :completed, result: %{rows: 3}} = run_outcome("value")
      assert %{state: :completed, result: nil} = run_outcome("value", result: :discard)
    end

    test "{:sleep, seconds} defers without counting an attempt" do
      job = run_outcome("sleep")
      assert job.state == :scheduled
      assert job.attempts == 0
      assert_in_delta DateTime.diff(job.scheduled_at, DateTime.utc_now()), 60, 3
    end

    test "{:discard, reason} discards without retry" do
      assert %{state: :discarded, attempts: 0} = run_outcome("discard")
    end

    test "failures retry with backoff while attempts remain" do
      for outcome <- ["error", "retry", "bad_sleep", "raise", "throw", "exit"] do
        job = run_outcome(outcome)
        assert job.state == :retryable, outcome
        assert job.attempts == 1, outcome
        assert_in_delta DateTime.diff(job.available_at, DateTime.utc_now()), 5, 3
      end
    end

    test "recorded errors" do
      assert %{last_error: error} = run_outcome("bad_sleep")
      assert error =~ "invalid_sleep"
      assert %{last_error: error} = run_outcome("raise")
      assert error =~ "RuntimeError"
      assert %{last_error: error} = run_outcome("throw")
      assert error =~ "throw"
      assert %{last_error: error} = run_outcome("exit")
      assert error =~ "exit"
    end

    test "failures at max_attempts go to :dead, and {:retry, _} is not exempt" do
      for outcome <- ["error", "retry", "raise"] do
        assert %{state: :dead, attempts: 1} = run_outcome(outcome, max_attempts: 1)
      end
    end

    test "telemetry for claim, retry and dead" do
      events =
        for suffix <-
              [
                [:dispatcher, :poll],
                [:job, :claimed],
                [:job, :started],
                [:job, :completed],
                [:job, :stop],
                [:job, :sleep],
                [:job, :discard],
                [:job, :retried],
                [:job, :retry],
                [:job, :dead],
                [:job, :failed]
              ],
            do: [:kathikon | suffix]

      SchedulingEnv.attach!(events, :event)

      collect = fn id ->
        {:ok, _} =
          TestSupport.await_job(id, &(&1.state not in [:available, :claimed, :running]), 15_000)

        Process.sleep(50)
        drain(id, [])
      end

      run = fn outcome, opts ->
        {:ok, job} =
          Kathikon.insert(
            MyApp.OutcomeWorker,
            %{"outcome" => outcome},
            [queue: :integration] ++ opts
          )

        collect.(job.id)
      end

      assert run.("ok", []) == [
               [:kathikon, :dispatcher, :poll],
               [:kathikon, :job, :claimed],
               [:kathikon, :job, :started],
               [:kathikon, :job, :completed],
               [:kathikon, :job, :stop]
             ]

      assert run.("sleep", []) |> Enum.drop(3) == [[:kathikon, :job, :sleep]]
      assert run.("discard", []) |> Enum.drop(3) == [[:kathikon, :job, :discard]]

      assert run.("error", []) |> Enum.drop(3) ==
               [[:kathikon, :job, :retried], [:kathikon, :job, :retry]]

      assert run.("error", max_attempts: 1) |> Enum.drop(3) ==
               [[:kathikon, :job, :dead], [:kathikon, :job, :failed]]
    end

    defp drain(id, acc) do
      receive do
        {:event, event, _measurements, %{job_id: ^id}} -> drain(id, acc ++ [event])
      after
        0 -> acc
      end
    end
  end

  describe "Kathikon.QueueControl" do
    test "a paused queue keeps its jobs and a resumed queue runs them" do
      {:ok, job} = Kathikon.insert(MyApp.OutcomeWorker, %{"outcome" => "ok"}, queue: :integration)
      Process.sleep(200)
      assert {:ok, %{state: :available}} = Kathikon.fetch(job.id)

      Kathikon.resume_queue(:integration)
      assert {:ok, %{state: :completed}} = TestSupport.await_state(job.id, :completed, 15_000)
    end
  end

  describe "Kathikon.Pruner" do
    test "deletes finished jobs after retention and keeps dead jobs" do
      Kathikon.resume_queue(:integration)

      {:ok, done} =
        Kathikon.insert(MyApp.OutcomeWorker, %{"outcome" => "ok"}, queue: :integration)

      {:ok, dead} =
        Kathikon.insert(MyApp.OutcomeWorker, %{"outcome" => "error"},
          queue: :integration,
          max_attempts: 1
        )

      {:ok, _} = TestSupport.await_state(dead.id, :dead, 15_000)

      SchedulingEnv.attach!([[:kathikon, :job, :prune], [:kathikon, :pruner, :tick]], :pruned)

      start_supervised!({Kathikon.Pruner, name: false, interval: 20})
      id = done.id

      assert_receive {:pruned, [:kathikon, :job, :prune], %{},
                      %{job_id: ^id, state: :completed, queue: :integration}},
                     10_000

      assert_receive {:pruned, [:kathikon, :pruner, :tick], %{pruned: pruned}, %{}}, 10_000
      assert pruned >= 1
      assert :ok = TestSupport.await_gone(done.id)
      Process.sleep(150)
      assert {:ok, %{state: :dead}} = Kathikon.fetch(dead.id)
    end
  end
end

defmodule Kathikon.Doctests.SchedulingQuantumTest do
  use Kathikon.DocCase

  alias Kathikon.Doctests.SchedulingEnv

  alias Kathikon.Scheduler.Quantum, as: QuantumAdapter

  doctest Kathikon.Scheduler.Quantum

  setup do
    SchedulingEnv.snapshot_env!()
    Application.put_env(:kathikon, :quantum_available, true)
    Application.put_env(:kathikon, :quantum_scheduler, MyApp.InMemoryQuantum)
    :ok
  end

  test "errors common to all functions" do
    alias Kathikon.Scheduler.Quantum

    Application.put_env(:kathikon, :quantum_available, false)
    assert {:error, :quantum_not_available} = Quantum.schedule_once(MyApp.EmailWorker, %{}, in: 1)
    assert {:error, :quantum_not_available} = Quantum.fetch_schedule(:a)
    assert {:error, :quantum_not_available} = Quantum.cancel_schedule(:a)
    assert {:error, :quantum_not_available} = Quantum.list_schedules()
    assert {:error, :quantum_not_available} = Quantum.update_schedule(:a, cron: "@daily")

    Application.put_env(:kathikon, :quantum_available, true)
    Application.put_env(:kathikon, :quantum_scheduler, Not.A.Module)
    assert {:error, :quantum_scheduler_not_loaded} = Quantum.list_schedules()

    Application.delete_env(:kathikon, :quantum_scheduler)
    assert {:error, :quantum_scheduler_not_configured} = Quantum.list_schedules()

    # The cron check comes first.
    assert {:error, :invalid_cron} =
             Quantum.schedule_recurring(MyApp.DigestWorker, %{}, cron: "nope")
  end

  test "the registered task inserts a Kathikon job with the remaining options" do
    Application.put_env(:kathikon, :quantum_scheduler, Kathikon.Scheduler.Quantum.Mock)
    test_pid = self()

    Mox.expect(Kathikon.Scheduler.Quantum.Mock, :add_job, fn name, opts ->
      send(test_pid, {:add_job, name, opts})
      {:ok, name}
    end)

    assert {:ok, :digest} =
             QuantumAdapter.schedule_recurring(MyApp.DigestWorker, %{"a" => 1},
               cron: "@daily",
               name: :digest,
               queue: :priority,
               priority: 4
             )

    assert_received {:add_job, :digest, opts}
    assert opts[:schedule] == "@daily"
    assert opts[:run_strategy] == Quantum.RunStrategy.Local
    assert {Kathikon.Scheduler.Quantum, :enqueue, [worker, args, job_opts]} = opts[:task]
    assert job_opts == [queue: :priority, priority: 4]

    assert {:ok, job} = QuantumAdapter.enqueue(worker, args, job_opts)
    assert {job.queue, job.priority} == {:priority, 4}
    Mox.verify!()
  end
end

defmodule Kathikon.Doctests.SchedulingQueueTest do
  use Kathikon.DocCase

  alias Kathikon.Doctests.SchedulingEnv
  alias Kathikon.TestSupport

  doctest Kathikon.Queue

  setup do
    SchedulingEnv.snapshot_env!()
    stop_dispatchers()

    on_exit(fn ->
      Application.delete_env(:kathikon, :dispatch)
      Kathikon.Queue.start_configured()
    end)

    :ok
  end

  # The registry drops a name a moment after its process exits. Wait for that.
  defp stop_dispatchers do
    queues = Kathikon.Config.queue_names()
    Enum.each(queues, &TestSupport.stop_dispatcher/1)

    Enum.each(queues, fn queue ->
      wait_until(fn -> Registry.lookup(Kathikon.Registry, {:dispatcher, queue}) == [] end)
    end)
  end

  defp wait_until(fun, attempts \\ 100) do
    cond do
      fun.() -> :ok
      attempts == 0 -> flunk("registry entry did not go away")
      true -> Process.sleep(10) && wait_until(fun, attempts - 1)
    end
  end

  test "an unlisted queue gets a dispatcher with the default concurrency" do
    assert :ok = Kathikon.Queue.ensure_started(:doc_unlisted)
    assert [{pid, _}] = Registry.lookup(Kathikon.Registry, {:dispatcher, :doc_unlisted})
    assert :sys.get_state(pid).concurrency == 10
    TestSupport.stop_dispatcher(:doc_unlisted)
  end

  test "a listed queue gets its configured concurrency" do
    assert :ok = Kathikon.Queue.start_configured()
    assert [{pid, _}] = Registry.lookup(Kathikon.Registry, {:dispatcher, :priority})
    assert :sys.get_state(pid).concurrency == 1
  end

  test "dispatch: false makes start_configured start nothing" do
    Application.put_env(:kathikon, :dispatch, false)
    assert :ok = Kathikon.Queue.start_configured()

    for queue <- Kathikon.Config.queue_names() do
      assert [] = Registry.lookup(Kathikon.Registry, {:dispatcher, queue})
    end
  end
end
