defmodule Kathikon.StorageContract do
  @moduledoc false

  # One set of behavioural tests that every storage backend must pass. A backend
  # test module does `use Kathikon.StorageContract, backend: MyBackend`.
  #
  # Tests go through the `Kathikon.Storage` facade with a per-process backend
  # override, the way the rest of Kathikon reaches storage. Concurrent tests call
  # the backend module directly, because spawned tasks do not inherit the override.

  defmacro __using__(opts) do
    backend = Keyword.fetch!(opts, :backend)
    tags = [:storage_contract | Keyword.get(opts, :tags, [])]

    quote do
      use ExUnit.Case, async: false

      for tag <- unquote(tags), do: @moduletag(tag)

      alias Kathikon.{Job, Storage, Unique}
      alias Kathikon.Workers.{FailWorker, SuccessWorker}

      @backend unquote(backend)

      setup do
        :ok = @backend.setup()
        :ok = @backend.clear_jobs!()
        # Live dispatchers would claim the fixtures these tests insert.
        queues = Kathikon.Config.queue_names()
        Enum.each(queues, &Kathikon.pause_queue/1)
        on_exit(fn -> Enum.each(queues, &Kathikon.resume_queue/1) end)

        Storage.set_test_backend!(@backend)
        on_exit(fn -> @backend.clear_jobs!() end)
        :ok
      end

      # -- helpers -----------------------------------------------------------

      defp build(opts \\ []) do
        {worker, opts} = Keyword.pop(opts, :worker, SuccessWorker)
        {args, opts} = Keyword.pop(opts, :args, %{})
        Job.build(worker, args, opts)
      end

      defp insert!(opts \\ []) do
        {:ok, job} = Storage.insert(build(opts))
        job
      end

      defp claimant do
        %{node: node(), pid: "test", claimed_at: DateTime.utc_now(), dispatcher_id: self()}
      end

      defp running!(opts \\ []) do
        job = insert!(opts)
        {:ok, claimed} = Storage.claim_job(job.id, claimant())
        {:ok, running} = Storage.start_job(claimed, claimant())
        running
      end

      defp state_of(id) do
        {:ok, job} = Storage.fetch(id)
        job.state
      end

      defp history_events(id) do
        {:ok, history} = Storage.list_history(id)
        Enum.map(history, & &1.event)
      end

      defp unique_for(worker, opts \\ []) do
        unique = Unique.resolve(worker, unique: Keyword.merge([period: 60], opts))
        fn job -> elem(Unique.prepare(job, unique), 1) end
      end

      defp insert_unique!(job, prepared), do: Storage.insert_prepared(job, prepared)

      # The map Kathikon.Batch builds when it opens a batch.
      defp batch_attrs(batch_id, overrides \\ []) do
        Map.merge(
          %{
            batch_id: batch_id,
            status: :running,
            success_count: 0,
            failure_count: 0,
            cancelled_count: 0,
            success_policy: :all_succeeded,
            on_complete: nil,
            created_at: DateTime.utc_now(),
            completed_at: nil,
            metadata: %{},
            queue: :default,
            child_job_ids: [],
            pending_count: 0,
            expected_count: 0
          },
          Map.new(overrides)
        )
      end

      defp age!(job, seconds) do
        {:ok, _} =
          Storage.update(%{job | inserted_at: DateTime.add(job.inserted_at, -seconds, :second)})

        :ok
      end

      # -- inserting and fetching -------------------------------------------

      describe "insert and fetch" do
        test "round-trips args, atoms and tuples unchanged" do
          args = %{"n" => 1, nested: %{list: [1, {:ok, "two"}]}}
          job = insert!(args: args, queue: :integration, priority: 4)

          assert {:ok, fetched} = Storage.fetch(job.id)
          assert fetched.args == args
          assert fetched.queue == :integration
          assert fetched.priority == 4
          assert fetched.worker == SuccessWorker
          assert fetched.state == :available
          assert %DateTime{} = fetched.inserted_at
        end

        test "get_job and insert_job work with the id-returning API" do
          job = build()
          assert {:ok, id} = Storage.insert_job(job)
          assert id == job.id
          assert {:ok, %{id: ^id}} = Storage.get_job(id)
        end

        test "a duplicate id is rejected" do
          job = insert!()
          assert {:error, _} = Storage.insert(build(id: job.id))
        end

        test "a missing job is not found" do
          assert {:error, :not_found} = Storage.fetch("missing")
          assert {:error, :not_found} = Storage.get_job("missing")
        end

        test "records an inserted history event" do
          job = insert!()
          assert :inserted in history_events(job.id)
        end

        test "update persists changes and update_job merges them" do
          job = insert!()
          assert {:ok, updated} = Storage.update_job(job.id, %{priority: 9})
          assert updated.priority == 9

          assert {:ok, again} = Storage.update(%{updated | queue: :priority})
          assert again.queue == :priority
          assert {:ok, %{queue: :priority, priority: 9}} = Storage.fetch(job.id)
        end

        test "sub-second timestamps survive the round trip" do
          at = ~U[2030-01-02 03:04:05.123456Z]
          job = insert!(schedule_at: at)
          assert {:ok, %{scheduled_at: ^at}} = Storage.fetch(job.id)
        end
      end

      # -- claiming ---------------------------------------------------------

      describe "claiming" do
        test "claims by priority, then by availability time" do
          low = insert!(priority: 0)
          high = insert!(priority: 5)
          mid = insert!(priority: 2)

          assert {:ok, claimed} = Storage.claim_available_jobs(:default, 3, claimant())
          assert Enum.map(claimed, & &1.id) == [high.id, mid.id, low.id]
          assert Enum.all?(claimed, &(&1.state == :claimed))
        end

        test "respects the limit and the queue" do
          for _ <- 1..4, do: insert!(queue: :default)
          other = insert!(queue: :integration)

          assert {:ok, two} = Storage.claim_available_jobs(:default, 2, claimant())
          assert length(two) == 2
          refute other.id in Enum.map(two, & &1.id)
          assert {:ok, [only]} = Storage.claim_available_jobs(:integration, 5, claimant())
          assert only.id == other.id
        end

        test "skips scheduled jobs and jobs that are not yet available" do
          insert!(schedule_in: 3600)
          assert {:ok, []} = Storage.claim_available_jobs(:default, 5, claimant())
        end

        test "claim_job rejects a job that is already running" do
          job = running!()
          assert {:error, _} = Storage.claim_job(job.id, claimant())
          assert state_of(job.id) == :running
        end

        test "claim_and_start_available_jobs returns running jobs" do
          job = insert!()

          assert {:ok, [running]} =
                   Storage.claim_and_start_available_jobs(:default, 5, claimant())

          assert running.id == job.id
          assert running.state == :running
        end

        test "claim/2 takes the next due job" do
          job = insert!()
          assert {:ok, claimed} = Storage.claim(:default, DateTime.utc_now())
          assert claimed.id == job.id
          assert :not_found = Storage.claim(:default, DateTime.utc_now())
        end

        test "concurrent claimers never receive the same job" do
          ids = for _ <- 1..30, do: insert!().id

          claimed =
            1..10
            |> Task.async_stream(
              fn _ ->
                {:ok, jobs} = @backend.claim_available_jobs(:default, 5, claimant())
                Enum.map(jobs, & &1.id)
              end,
              max_concurrency: 10,
              timeout: 30_000
            )
            |> Enum.flat_map(fn {:ok, ids} -> ids end)

          assert length(claimed) == length(Enum.uniq(claimed))
          assert Enum.sort(claimed) == Enum.sort(ids)
        end
      end

      # -- state transitions ------------------------------------------------

      describe "transitions" do
        test "claim, start and complete record history" do
          job = insert!()
          {:ok, claimed} = Storage.claim_job(job.id, claimant())
          {:ok, running} = Storage.start_job(claimed, claimant())
          assert running.state == :running

          assert {:ok, done} = Storage.complete_job(job.id, {:ok, "result"}, %{attempt: 1})
          assert done.state == :completed
          assert done.completed_at

          events = history_events(job.id)
          assert [:inserted, :claimed, :started, :completed] -- events == []
        end

        test "completing a job that is not running is rejected" do
          job = insert!()
          assert {:error, _} = Storage.complete_job(job.id, :ok, %{attempt: 1})
        end

        test "a failure with attempts left schedules a retry" do
          job = running!(worker: FailWorker, max_attempts: 3)
          assert {:ok, retry} = Storage.fail_job(job.id, :boom, %{attempt: 1})
          assert retry.state == :retryable
          assert retry.errors != []
          assert DateTime.compare(retry.available_at, DateTime.utc_now()) == :gt
        end

        test "the last failure moves the job to the dead letter queue" do
          job = running!(worker: FailWorker, max_attempts: 1)
          assert {:ok, dead} = Storage.fail_job(job.id, :boom, %{attempt: 1})
          assert dead.state == :dead

          assert {:ok, dead_jobs} = Storage.list_dead_jobs([])
          assert job.id in Enum.map(dead_jobs, & &1.id)
          assert :dead in history_events(job.id) or :failed in history_events(job.id)
        end

        test "retry_job makes a retryable job available now" do
          job = running!(max_attempts: 3)
          {:ok, %{state: :retryable}} = Storage.fail_job(job.id, :boom, %{attempt: 1})

          assert {:ok, revived} = Storage.retry_job(job.id, [])
          assert revived.state == :available
          assert state_of(job.id) == :available
          assert :retry_scheduled in history_events(job.id)
        end

        test "retry_job with a delay schedules the job" do
          job = running!(max_attempts: 3)
          {:ok, %{state: :retryable}} = Storage.fail_job(job.id, :boom, %{attempt: 1})

          assert {:ok, later} = Storage.retry_job(job.id, in: 3600)
          assert later.state == :scheduled
          assert later.scheduled_at
        end

        test "retry_job rejects a job that is not failed" do
          job = insert!()
          assert {:error, _} = Storage.retry_job(job.id, [])
        end

        test "discard_job and cancel_job end a job" do
          discarded = running!()
          assert {:ok, %{state: :discarded}} = Storage.discard_job(discarded.id, :bad, %{})

          cancelled = insert!()
          assert {:ok, %{state: :cancelled}} = Storage.cancel_job(cancelled.id, :stop, %{})
          assert state_of(cancelled.id) == :cancelled
        end

        test "cancel_job rejects a running job" do
          job = running!()
          assert {:error, _} = Storage.cancel_job(job.id, :stop, %{})
          assert state_of(job.id) == :running
        end

        test "move_to_dead_letter kills a job directly" do
          job = running!()
          assert {:ok, %{state: :dead}} = Storage.move_to_dead_letter(job.id, :manual, %{})
        end

        test "defer_job returns a running job to scheduled" do
          job = running!()
          at = DateTime.add(DateTime.utc_now(), 600, :second)

          assert {:ok, deferred} = Storage.defer_job(job.id, at, %{})
          assert deferred.state == :scheduled
          assert DateTime.compare(deferred.scheduled_at, at) == :eq
        end

        test "transitions on a missing job return not_found" do
          assert {:error, :not_found} = Storage.complete_job("missing", :ok, %{})
          assert {:error, :not_found} = Storage.fail_job("missing", :boom, %{})
          assert {:error, :not_found} = Storage.cancel_job("missing", :stop, %{})
        end
      end

      # -- scheduling and pruning ------------------------------------------

      describe "promotion and pruning" do
        test "promote_scheduled makes due jobs available and leaves future ones" do
          due = insert!(schedule_at: DateTime.add(DateTime.utc_now(), 1, :second))
          future = insert!(schedule_in: 3600)
          assert state_of(due.id) == :scheduled

          now = DateTime.add(DateTime.utc_now(), 5, :second)
          assert Storage.promote_scheduled(now) == 1
          assert state_of(due.id) == :available
          assert state_of(future.id) == :scheduled
          assert :scheduled in history_events(due.id)
        end

        test "prunable_jobs returns old terminal jobs only and delete removes them" do
          done = running!()
          {:ok, _} = Storage.complete_job(done.id, :ok, %{attempt: 1})
          live = insert!()

          past = DateTime.add(DateTime.utc_now(), -3600, :second)
          assert [] = Storage.prunable_jobs(past)

          future = DateTime.add(DateTime.utc_now(), 60, :second)
          assert [pruned] = Storage.prunable_jobs(future)
          assert pruned.id == done.id

          assert :ok = Storage.delete(done.id)
          assert {:error, :not_found} = Storage.fetch(done.id)
          assert {:ok, []} = Storage.list_history(done.id)
          assert {:ok, _} = Storage.fetch(live.id)
        end

        test "all/0 returns every job" do
          a = insert!()
          b = insert!(queue: :priority)
          assert Enum.sort(Enum.map(Storage.all(), & &1.id)) == Enum.sort([a.id, b.id])
        end
      end

      # -- listing ----------------------------------------------------------

      describe "prune" do
        defp finished!(n) do
          for _ <- 1..n do
            job = insert!()
            {:ok, _} = Storage.cancel_job(job.id, :test, %{})
            job.id
          end
        end

        test "deletes at most the limit, oldest first, with history" do
          ids = finished!(5)
          kept = insert!()
          future = DateTime.add(DateTime.utc_now(), 60, :second)

          assert {3, pruned} = Storage.prune(future, 3)
          assert Enum.map(pruned, & &1.id) |> Enum.sort() == Enum.sort(Enum.take(ids, 3))
          assert Enum.all?(pruned, &(&1.state == :cancelled and &1.queue == :default))

          for id <- Enum.take(ids, 3) do
            assert {:error, :not_found} = Storage.fetch(id)
            assert {:ok, []} = Storage.list_history(id)
          end

          assert {2, _} = Storage.prune(future, 3)
          assert {0, []} = Storage.prune(future, 3)
          assert {:ok, %{state: :available}} = Storage.fetch(kept.id)
        end

        test "leaves jobs finished after the cutoff" do
          finished!(2)
          assert {0, []} = Storage.prune(DateTime.add(DateTime.utc_now(), -60, :second), 10)
        end

        test "two pruners at once delete each job once" do
          ids = finished!(30)
          future = DateTime.add(DateTime.utc_now(), 60, :second)
          backend = @backend

          counts =
            1..2
            |> Enum.map(fn _ ->
              Task.async(fn ->
                Storage.set_test_backend!(backend)

                Stream.repeatedly(fn -> Storage.prune(future, 4) end)
                |> Enum.reduce_while(0, fn
                  {0, []}, total -> {:halt, total}
                  {count, _}, total -> {:cont, total + count}
                end)
              end)
            end)
            |> Enum.map(&Task.await(&1, 30_000))

          assert Enum.sum(counts) == length(ids)
          assert Enum.all?(ids, &match?({:error, :not_found}, Storage.fetch(&1)))
        end
      end

      describe "listing" do
        test "list_jobs filters by queue and state" do
          a = insert!(queue: :default)
          b = insert!(queue: :integration)
          running = running!(queue: :default)

          assert {:ok, jobs} = Storage.list_jobs(queue: :integration)
          assert Enum.map(jobs, & &1.id) == [b.id]

          assert {:ok, jobs} = Storage.list_jobs(queue: :default, state: :running)
          assert Enum.map(jobs, & &1.id) == [running.id]

          assert {:ok, all} = Storage.list_jobs([])
          assert a.id in Enum.map(all, & &1.id)
        end

        test "list_jobs_page pages with a total, newest first by default" do
          jobs = for n <- 1..5, do: insert!(args: %{"n" => n})
          for {job, n} <- Enum.with_index(jobs), do: age!(job, (5 - n) * 10)

          assert {:ok, %{jobs: first, total: 5}} = Storage.list_jobs_page(limit: 2, offset: 0)
          assert {:ok, %{jobs: second, total: 5}} = Storage.list_jobs_page(limit: 2, offset: 2)
          assert {:ok, %{jobs: third}} = Storage.list_jobs_page(limit: 2, offset: 4)

          paged = Enum.map(first ++ second ++ third, & &1.args["n"])
          assert paged == [5, 4, 3, 2, 1]

          assert {:ok, %{jobs: oldest}} = Storage.list_jobs_page(order: :oldest, limit: 1)
          assert [%{args: %{"n" => 1}}] = oldest
        end

        test "list_jobs_page filters by states and queue" do
          insert!(queue: :default)
          running = running!(queue: :integration)

          assert {:ok, %{jobs: [job], total: 1}} =
                   Storage.list_jobs_page(states: [:running], queue: :integration)

          assert job.id == running.id
        end

        test "history is returned oldest first" do
          job = insert!()

          for event <- [:custom_a, :custom_b] do
            :ok =
              Storage.insert_history_event(
                job.id,
                Kathikon.History.build_event(job.id, event, :available, :available)
              )
          end

          events = history_events(job.id)
          assert Enum.take(events, -2) == [:custom_a, :custom_b]
          assert hd(events) == :inserted
        end
      end

      # -- bulk insert ------------------------------------------------------

      describe "insert_jobs" do
        test "inserts many jobs across chunks and returns ids in order" do
          jobs = for n <- 1..25, do: build(args: %{"n" => n})

          assert {:ok, %{ids: ids, errors: []}} = Storage.insert_jobs(jobs, chunk_size: 10)
          assert ids == Enum.map(jobs, & &1.id)
          assert length(Storage.all()) == 25
        end

        test "keeps ids and error indexes in input order across many chunks" do
          taken = for _ <- 1..3, do: insert!()
          taken_at = %{6 => Enum.at(taken, 0), 32 => Enum.at(taken, 1), 57 => Enum.at(taken, 2)}

          jobs =
            for i <- 0..59 do
              case taken_at do
                %{^i => existing} -> build(id: existing.id)
                _ -> build(args: %{"n" => i})
              end
            end

          assert {:ok, %{ids: ids, errors: errors}} = Storage.insert_jobs(jobs, chunk_size: 4)

          fresh = for {job, i} <- Enum.with_index(jobs), i not in [6, 32, 57], do: job.id
          assert ids == fresh
          assert Enum.map(errors, &elem(&1, 0)) == [6, 32, 57]
        end

        test "writes no history by default and one row per job with history: true" do
          [quiet] = jobs = [build()]
          assert {:ok, %{ids: [_]}} = Storage.insert_jobs(jobs)
          assert history_events(quiet.id) == []

          [loud] = jobs = [build()]
          assert {:ok, %{ids: [_]}} = Storage.insert_jobs(jobs, history: true)
          assert history_events(loud.id) == [:inserted]
        end

        test "reports an existing id as an error and keeps going" do
          existing = insert!()
          fresh = build()

          assert {:ok, %{ids: ids, errors: [{0, _}]}} =
                   Storage.insert_jobs([build(id: existing.id), fresh])

          assert ids == [fresh.id]
          assert {:ok, _} = Storage.fetch(fresh.id)
        end

        test "on_error: :abort stops at the first error" do
          existing = insert!()
          later = build()

          result = Storage.insert_jobs([build(id: existing.id), later], on_error: :abort)

          assert match?({:ok, %{errors: [_ | _]}}, result) or match?({:error, _}, result)
          assert {:error, :not_found} = Storage.fetch(later.id)
        end

        test "carries a batch_id onto the stored rows" do
          job = build(batch_id: "batch-1")
          assert {:ok, %{ids: [id]}} = Storage.insert_jobs([job])
          assert {:ok, %{batch_id: "batch-1"}} = Storage.fetch(id)
        end

        test "an empty list inserts nothing" do
          assert {:ok, %{ids: [], errors: []}} = Storage.insert_jobs([])
        end
      end

      # -- uniqueness -------------------------------------------------------

      describe "uniqueness" do
        test "a duplicate within the period coalesces onto the first job" do
          prepare = unique_for(SuccessWorker)
          first = build(args: %{"id" => 1})
          second = build(args: %{"id" => 1})

          assert {:ok, a} = insert_unique!(first, prepare.(first))
          assert {:ok, b} = insert_unique!(second, prepare.(second))
          assert a.id == b.id
          assert length(Storage.all()) == 1
        end

        test "different args are different jobs" do
          prepare = unique_for(SuccessWorker, criteria: & &1.args)
          a = build(args: %{"id" => 1})
          b = build(args: %{"id" => 2})

          assert {:ok, first} = insert_unique!(a, prepare.(a))
          assert {:ok, second} = insert_unique!(b, prepare.(b))
          assert first.id != second.id
        end

        test "on_conflict: :error returns an error" do
          prepare = unique_for(SuccessWorker, on_conflict: :error)
          a = build()
          b = build()

          assert {:ok, _} = insert_unique!(a, prepare.(a))
          assert {:error, :unique} = insert_unique!(b, prepare.(b))
        end

        test "a duplicate outside the period is inserted" do
          prepare = unique_for(SuccessWorker, period: 30)
          a = build()
          assert {:ok, first} = insert_unique!(a, prepare.(a))
          :ok = age!(first, 120)

          b = build()
          assert {:ok, second} = insert_unique!(b, prepare.(b))
          assert second.id != first.id
        end

        test "period: :infinity never expires" do
          prepare = unique_for(SuccessWorker, period: :infinity)
          a = build()
          assert {:ok, first} = insert_unique!(a, prepare.(a))
          :ok = age!(first, 10 * 365 * 86_400)

          b = build()
          assert {:ok, second} = insert_unique!(b, prepare.(b))
          assert second.id == first.id
        end

        test "completed jobs block duplicates, dead jobs do not (default states)" do
          prepare = unique_for(SuccessWorker)

          a = build()
          assert {:ok, first} = insert_unique!(a, prepare.(a))
          {:ok, claimed} = Storage.claim_job(first.id, claimant())
          {:ok, running} = Storage.start_job(claimed, claimant())
          {:ok, _} = Storage.complete_job(running.id, :ok, %{attempt: 1})

          b = build()
          assert {:ok, same} = insert_unique!(b, prepare.(b))
          assert same.id == first.id
          assert same.state == :completed

          {:ok, _} = Storage.update(%{same | state: :dead})
          c = build()
          assert {:ok, fresh} = insert_unique!(c, prepare.(c))
          assert fresh.id != first.id
        end

        test "timestamp: :scheduled_at anchors the period on the scheduled time" do
          prepare = unique_for(SuccessWorker, timestamp: :scheduled_at, period: 60)
          soon = DateTime.add(DateTime.utc_now(), 3600, :second)

          a = build(schedule_at: soon)
          assert {:ok, first} = insert_unique!(a, prepare.(a))

          # inserted_at is two hours old, but the scheduled time is still ahead,
          # so a :scheduled_at anchor still treats it as a duplicate.
          :ok = age!(first, 7200)

          b = build(schedule_at: DateTime.add(soon, 5, :second))
          assert {:ok, second} = insert_unique!(b, prepare.(b))
          assert second.id == first.id

          by_insert = unique_for(SuccessWorker, timestamp: :inserted_at, period: 60)
          c = build(schedule_at: soon)
          assert {:ok, third} = insert_unique!(c, by_insert.(c))
          assert third.id != first.id
        end

        test "deleting a job frees its fingerprint, even while the job is live" do
          prepare = unique_for(SuccessWorker)
          a = build()
          assert {:ok, first} = insert_unique!(a, prepare.(a))
          assert :ok = Storage.delete(first.id)

          b = build()
          assert {:ok, second} = insert_unique!(b, prepare.(b))
          assert second.id != first.id
          assert second.id == b.id
        end

        test "a completed job keeps blocking duplicates until it is deleted" do
          prepare = unique_for(SuccessWorker)
          a = build()
          assert {:ok, first} = insert_unique!(a, prepare.(a))
          {:ok, _} = Storage.update(%{first | state: :completed})

          b = build()
          assert {:ok, same} = insert_unique!(b, prepare.(b))
          assert same.id == first.id

          assert :ok = Storage.delete(first.id)
          c = build()
          assert {:ok, fresh} = insert_unique!(c, prepare.(c))
          assert fresh.id == c.id
        end

        test "insert_jobs coalesces unique jobs, including within one chunk" do
          prepare = unique_for(SuccessWorker)
          a = build(args: %{"k" => 1})
          b = build(args: %{"k" => 1})
          c = build(args: %{"k" => 2})

          jobs = [a, b, c]

          assert {:ok, %{ids: ids, errors: []}} =
                   Storage.insert_jobs(jobs, unique_opts: Enum.map(jobs, prepare))

          assert ids == [a.id, a.id, c.id]
          assert length(Storage.all()) == 2

          d = build(args: %{"k" => 1})

          assert {:ok, %{ids: [existing]}} =
                   Storage.insert_jobs([d], unique_opts: [prepare.(d)])

          assert existing == a.id
          assert length(Storage.all()) == 2
        end

        test "concurrent unique inserts of the same job produce exactly one row" do
          prepare = unique_for(SuccessWorker)

          ids =
            1..50
            |> Task.async_stream(
              fn _ ->
                job = build(args: %{"same" => true})
                {:ok, stored} = @backend.insert_unique(job, prepare.(job))
                stored.id
              end,
              max_concurrency: 25,
              timeout: 60_000
            )
            |> Enum.map(fn {:ok, id} -> id end)

          assert length(Enum.uniq(ids)) == 1
          assert length(Storage.all()) == 1
        end
      end

      # -- batches ----------------------------------------------------------

      describe "batches" do
        test "start_batch moves the parent to waiting and records the children" do
          parent = running!()

          children = [
            build(args: %{"n" => 1}),
            build(args: %{"n" => 2})
          ]

          assert {:ok, batch} =
                   Storage.start_batch(parent.id, children, batch_attrs("batch-a"))

          assert batch.pending_count == 2
          assert length(batch.child_job_ids) == 2
          assert state_of(parent.id) == :waiting_for_children
          assert {:ok, %{batch_id: "batch-a"}} = Storage.fetch_batch("batch-a")
          assert "batch-a" in Enum.map(Storage.list_batches(), & &1.batch_id)
        end

        test "start_batch needs a running parent" do
          parent = insert!()
          assert {:error, _} = Storage.start_batch(parent.id, [build()], batch_attrs("b"))
        end

        test "finishing the last child reports the batch complete" do
          parent = running!()
          children = [build(batch_id: "batch-b"), build(batch_id: "batch-b")]

          {:ok, batch} =
            Storage.start_batch(parent.id, children, batch_attrs("batch-b"))

          [first, second] = batch.child_job_ids

          for id <- [first, second] do
            {:ok, claimed} = Storage.claim_job(id, claimant())
            {:ok, running} = Storage.start_job(claimed, claimant())
            {:ok, done} = Storage.complete_job(running.id, :ok, %{attempt: 1})

            case Storage.record_batch_child_finished(done) do
              {:ok, :pending, _} when id == first -> :ok
              {:ok, :complete, _, _} when id == second -> :ok
              other -> flunk("unexpected intent #{inspect(other)} for #{id}")
            end
          end
        end

        test "open, append and close a streamed batch" do
          parent = running!()

          assert {:ok, batch} =
                   Storage.open_batch(parent.id, batch_attrs("batch-c", status: :loading))

          assert batch.status == :loading
          assert state_of(parent.id) == :running

          children = [build(batch_id: "batch-c"), build(batch_id: "batch-c")]
          assert {:ok, %{ids: ids}} = Storage.insert_jobs(children)
          assert {:ok, appended} = Storage.record_batch_appended("batch-c", ids)
          assert appended.expected_count == 2

          assert match?({:ok, :pending, _}, Storage.close_batch("batch-c"))
          assert state_of(parent.id) == :waiting_for_children
        end

        test "write_batch upserts and fetch_batch reads it back" do
          assert {:error, :not_found} = Storage.fetch_batch("none")
          batch = batch_attrs("batch-d", parent_job_id: "p")
          assert {:ok, _} = Storage.write_batch(batch)
          assert {:ok, %{status: :running}} = Storage.fetch_batch("batch-d")

          assert {:ok, _} = Storage.write_batch(%{batch | status: :completed})
          assert {:ok, %{status: :completed}} = Storage.fetch_batch("batch-d")
        end
      end

      # -- schedules --------------------------------------------------------

      describe "schedules" do
        test "write, fetch, list and delete" do
          schedule = %{id: "nightly", cron: "0 3 * * *", worker: SuccessWorker, args: %{}}

          assert {:error, :not_found} = Storage.fetch_schedule("nightly")
          assert {:ok, _} = Storage.write_schedule(schedule)
          assert {:ok, %{id: "nightly", cron: "0 3 * * *"}} = Storage.fetch_schedule("nightly")
          assert "nightly" in Enum.map(Storage.list_schedules(), & &1.id)

          assert {:ok, _} = Storage.write_schedule(%{schedule | cron: "0 4 * * *"})
          assert {:ok, %{cron: "0 4 * * *"}} = Storage.fetch_schedule("nightly")

          assert :ok = Storage.delete_schedule("nightly")
          assert {:error, :not_found} = Storage.fetch_schedule("nightly")
          assert Storage.list_schedules() == []
        end
      end

      describe "lock_schedule" do
        defp schedule!(attrs \\ []) do
          schedule =
            Map.merge(
              %{
                id: "s-#{System.unique_integer([:positive])}",
                worker: SuccessWorker,
                args: %{},
                cron: "* * * * *",
                queue: :default,
                opts: [],
                inserted_at: DateTime.utc_now(),
                last_fired_at: nil
              },
              Map.new(attrs)
            )

          {:ok, _} = Storage.write_schedule(schedule)
          schedule
        end

        defp default_jobs do
          {:ok, jobs} = Storage.list_jobs(queue: :default)
          jobs
        end

        # Runs `fun` in two processes released at the same moment. The backend
        # override is per process, so each task sets it.
        defp race(fun) do
          parent = self()

          tasks =
            for n <- 1..2 do
              Task.async(fn ->
                Storage.set_test_backend!(@backend)
                send(parent, {:ready, self()})
                receive do: (:go -> fun.(n))
              end)
            end

          pids = for _ <- 1..2, do: receive(do: ({:ready, pid} -> pid))
          Enum.each(pids, &send(&1, :go))
          Enum.map(tasks, &Task.await(&1, 30_000))
        end

        test "writes, commits, rolls back and reports a missing schedule" do
          schedule = schedule!()

          assert {:ok, :moved} =
                   Storage.lock_schedule(schedule.id, fn s ->
                     {:write, %{s | cron: "0 4 * * *"}, :moved}
                   end)

          assert {:ok, %{cron: "0 4 * * *"}} = Storage.fetch_schedule(schedule.id)
          assert {:ok, :kept} = Storage.lock_schedule(schedule.id, fn _ -> {:ok, :kept} end)
          assert {:error, :nope} = Storage.lock_schedule(schedule.id, fn _ -> {:error, :nope} end)
          assert {:error, :not_found} = Storage.lock_schedule("missing", fn _ -> {:ok, :x} end)
        end

        test "an error rolls back a job the function inserted" do
          schedule = schedule!()

          assert {:error, :boom} =
                   Storage.lock_schedule(schedule.id, fn s ->
                     {:ok, _job} = Kathikon.insert(SuccessWorker, %{"rolled" => "back"})
                     _ = s
                     {:error, :boom}
                   end)

          assert default_jobs() == []
        end

        test "two cron ticks at the same moment fire a run once" do
          for _trial <- 1..20 do
            :ok = @backend.clear_jobs!()
            _schedule = schedule!()
            now = DateTime.utc_now()

            fired = race(fn _n -> Kathikon.Scheduler.BuiltIn.fire_due_schedules(now) end)

            assert Enum.sort(fired) == [0, 1]
            assert length(default_jobs()) == 1
          end
        end

        test "two nodes whose clocks differ within the minute fire a run once" do
          minute = DateTime.utc_now() |> Map.merge(%{second: 0, microsecond: {0, 6}})

          for _trial <- 1..10 do
            :ok = @backend.clear_jobs!()
            _schedule = schedule!()

            fired =
              race(fn n ->
                now = DateTime.add(minute, n * 400, :millisecond)
                Kathikon.Scheduler.BuiltIn.fire_due_schedules(now)
              end)

            assert Enum.sort(fired) == [0, 1]
            assert length(default_jobs()) == 1
          end
        end

        test "a failed insert leaves the run due" do
          schedule = schedule!(opts: [schedule_at: :not_a_time])

          assert Kathikon.Scheduler.BuiltIn.fire_due_schedules(DateTime.utc_now()) == 0
          assert {:ok, %{last_fired_at: nil}} = Storage.fetch_schedule(schedule.id)
          assert default_jobs() == []
        end

        test "an update waits for a run that holds the lock and keeps its last_fired_at" do
          schedule = schedule!()
          fired_at = DateTime.utc_now()

          {:ok, update} =
            Storage.lock_schedule(schedule.id, fn s ->
              update =
                Task.async(fn ->
                  Storage.set_test_backend!(@backend)
                  Kathikon.Scheduler.BuiltIn.update_schedule(s.id, queue: :priority)
                end)

              # The update cannot finish while this transaction holds the lock.
              assert Task.yield(update, 200) == nil
              {:write, %{s | last_fired_at: fired_at}, update}
            end)

          assert {:ok, _} = Task.await(update, 30_000)
          assert {:ok, stored} = Storage.fetch_schedule(schedule.id)
          assert stored.queue == :priority
          assert DateTime.compare(stored.last_fired_at, fired_at) == :eq
        end
      end
    end
  end
end
