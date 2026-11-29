defmodule Kathikon.Doctests.StorageTest do
  use Kathikon.DocCase

  # The examples assume the default Mnesia backend.
  @moduletag :mnesia_only

  doctest Kathikon.Storage
  doctest Kathikon.Storage.Mnesia
  doctest Kathikon.Storage.Mnesia.Context
end

defmodule Kathikon.Doctests.StorageExamplesTest do
  # Compiles and runs the implementation examples that the moduledocs show, so the
  # documentation cannot drift from code that works.
  use Kathikon.DocCase

  alias Kathikon.{Job, Storage}
  alias Kathikon.Storage.Mnesia, as: MnesiaStorage
  alias Kathikon.Storage.Mnesia.Context

  # The fenced ```elixir block in the moduledoc of `module` that contains `marker`.
  defp fenced_example(module, marker) do
    {:docs_v1, _, _, _, %{"en" => moduledoc}, _, _} = Code.fetch_docs(module)

    ~r/```elixir\n(.*?)```/s
    |> Regex.scan(moduledoc, capture: :all_but_first)
    |> List.flatten()
    |> Enum.find(&String.contains?(&1, marker))
    |> String.trim_trailing()
  end

  # Compiles `code` and fails on any compiler warning. Unloads the modules afterwards.
  defp compile_clean!(code) do
    {compiled, diagnostics} = Code.with_diagnostics(fn -> Code.compile_string(code) end)
    assert diagnostics == []
    modules = Enum.map(compiled, &elem(&1, 0))

    on_exit(fn ->
      Enum.each(modules, fn module ->
        :code.purge(module)
        :code.delete(module)
      end)
    end)

    modules
  end

  # Resolved at runtime: the module only exists after the setup block compiles it.
  defp memory_storage, do: Module.concat(MyApp, MemoryStorage)

  defp formatted?(code), do: code |> Code.format_string!() |> IO.iodata_to_binary() == code

  defp claimant do
    %{node: node(), pid: "doc", claimed_at: DateTime.utc_now(), dispatcher_id: self()}
  end

  defp start!(job) do
    {:ok, _} = Storage.insert(job)
    {:ok, [running]} = Storage.claim_and_start_available_jobs(job.queue, 1, claimant())
    running
  end

  describe "Kathikon.Storage backend example" do
    setup do
      code = fenced_example(Storage, "defmodule MyApp.MemoryStorage")
      assert [MyApp.MemoryStorage] = compile_clean!(code)

      on_exit(fn ->
        if pid = Process.whereis(MyApp.MemoryStorage), do: Agent.stop(pid)
      end)

      Storage.set_test_backend!(MyApp.MemoryStorage)
      :ok = Storage.setup()
      :ok = Storage.clear_jobs!()
      %{code: code}
    end

    test "is formatted", %{code: code} do
      assert formatted?(code)
    end

    test "implements every required callback" do
      callbacks = Storage.behaviour_info(:callbacks)
      optional = Storage.behaviour_info(:optional_callbacks)

      assert (callbacks -- optional) -- memory_storage().__info__(:functions) == []
    end

    test "setup is idempotent and clear_jobs! empties the store" do
      assert :ok = Storage.setup()
      {:ok, _} = Storage.insert(Job.build(MyApp.EmailWorker, %{}, []))
      assert :ok = Storage.reset!()
      assert Storage.all() == []
    end

    test "inserts, claims, runs and completes a job" do
      job = Job.build(MyApp.EmailWorker, %{"to" => "a@b.com"}, [])
      assert {:ok, %{state: :available}} = Storage.insert(job)
      assert {:error, {:already_exists, _}} = Storage.insert(job)
      assert {:ok, %{args: %{"to" => "a@b.com"}}} = Storage.fetch(job.id)
      assert {:error, :not_found} = Storage.get_job("missing")

      assert {:ok, [running]} = Storage.claim_and_start_available_jobs(:default, 5, claimant())
      assert running.id == job.id
      assert running.state == :running
      assert {:ok, []} = Storage.claim_and_start_available_jobs(:default, 5, claimant())

      assert {:ok, %{state: :completed}} = Storage.complete_job(job.id, :ok, %{attempt: 1})
      assert {:error, {:invalid_state, :completed}} = Storage.complete_job(job.id, :ok, %{})

      assert {:ok, events} = Storage.list_history(job.id)
      assert Enum.map(events, & &1.event) == [:inserted, :claimed, :started, :completed]

      assert [pruned] = Storage.prunable_jobs(DateTime.add(DateTime.utc_now(), 60, :second))
      assert pruned.id == job.id
      assert :ok = Storage.delete(job.id)
      assert {:error, :not_found} = Storage.fetch(job.id)
      assert {:ok, []} = Storage.list_history(job.id)
    end

    test "claims by priority, then claims one job at a time with claim_job" do
      low = Job.build(MyApp.EmailWorker, %{}, priority: 0)
      high = Job.build(MyApp.EmailWorker, %{}, priority: 5)
      {:ok, _} = Storage.insert(low)
      {:ok, _} = Storage.insert(high)

      assert {:ok, [first]} = Storage.claim_available_jobs(:default, 1, claimant())
      assert first.id == high.id
      assert {:error, :already_claimed} = Storage.claim_job(first.id, claimant())

      later = Job.build(MyApp.EmailWorker, %{}, schedule_in: 3600)
      {:ok, _} = Storage.insert(later)
      assert {:error, :not_claimable} = Storage.claim_job(later.id, claimant())

      assert {:ok, %{state: :running}} = Storage.start_job(first, claimant(), DateTime.utc_now())
    end

    test "failing retries with backoff and then dead-letters" do
      job = Job.build(MyApp.FlakyWorker, %{}, max_attempts: 2)
      start!(job)

      assert {:ok, retry} = Storage.fail_job(job.id, :timeout, %{attempt: 1})
      assert {retry.state, retry.attempts, retry.last_error} == {:retryable, 1, ":timeout"}
      assert DateTime.compare(retry.available_at, DateTime.utc_now()) == :gt

      assert {:ok, %{state: :available}} = Storage.retry_job(job.id, [])
      {:ok, [_running]} = Storage.claim_and_start_available_jobs(:default, 1, claimant())
      assert {:ok, %{state: :dead}} = Storage.fail_job(job.id, :timeout, %{attempt: 2})
      assert {:ok, [%{id: id}]} = Storage.list_dead_jobs([])
      assert id == job.id
    end

    test "cancel, discard, dead letter and defer end or pause a job" do
      cancelled = Job.build(MyApp.EmailWorker, %{}, [])
      {:ok, _} = Storage.insert(cancelled)
      assert {:ok, %{state: :cancelled}} = Storage.cancel_job(cancelled.id, :stop, %{})

      discarded = start!(Job.build(MyApp.EmailWorker, %{}, []))
      assert {:ok, %{state: :discarded}} = Storage.discard_job(discarded.id, :bad, %{})

      dead = start!(Job.build(MyApp.EmailWorker, %{}, []))
      assert {:ok, %{state: :dead}} = Storage.move_to_dead_letter(dead.id, :manual, %{})

      deferred = start!(Job.build(MyApp.EmailWorker, %{}, []))
      at = DateTime.add(DateTime.utc_now(), 60, :second)
      assert {:ok, %{state: :scheduled}} = Storage.defer_job(deferred.id, at, %{})
    end

    test "promotes due scheduled jobs and lists jobs by queue and state" do
      later = Job.build(MyApp.EmailWorker, %{}, schedule_in: 3600)
      other = Job.build(MyApp.EmailWorker, %{}, queue: :priority)
      {:ok, _} = Storage.insert(later)
      {:ok, _} = Storage.insert(other)

      assert Storage.promote_scheduled(DateTime.utc_now()) == 0
      assert Storage.promote_scheduled(DateTime.add(DateTime.utc_now(), 7200, :second)) == 1
      assert {:ok, %{state: :available}} = Storage.fetch(later.id)

      assert {:ok, [%{id: id}]} = Storage.list_jobs(queue: :priority, state: :available)
      assert id == other.id
      assert {:ok, %{jobs: [_], total: 2}} = Storage.list_jobs_page(limit: 1)
    end
  end

  describe "Kathikon.Storage.Mnesia.Context example" do
    # Reads the Mnesia tables, which exist only when Mnesia is the backend.
    @describetag :mnesia_only

    def handle(_event, measurements, _metadata, pid), do: send(pid, {:transaction, measurements})

    setup do
      code = fenced_example(Context, "defmodule MyApp.TimedContext")
      assert [MyApp.TimedContext] = compile_clean!(code)

      :ok =
        :telemetry.attach(
          "doc-timed-context",
          [:my_app, :mnesia, :transaction],
          &__MODULE__.handle/4,
          self()
        )

      previous = Application.get_env(:kathikon, :mnesia_context)

      on_exit(fn ->
        if previous,
          do: Application.put_env(:kathikon, :mnesia_context, previous),
          else: Application.delete_env(:kathikon, :mnesia_context)

        :telemetry.detach("doc-timed-context")
      end)

      %{code: code}
    end

    test "is formatted", %{code: code} do
      assert formatted?(code)
    end

    test "wraps every Mnesia transaction" do
      Application.put_env(:kathikon, :mnesia_context, MyApp.TimedContext)

      assert {:error, :not_found} = MnesiaStorage.get_job("missing")
      assert_receive {:transaction, %{duration: duration}}
      assert is_integer(duration)

      timed = Module.concat(MyApp, TimedContext)
      assert {:atomic, :ok} = timed.transaction(fn -> :ok end)

      assert {:aborted, :nope} =
               timed.transaction(fn -> timed.abort(:nope) end)
    end
  end
end
