defmodule Kathikon.Test.EctoMigrationPinnedV1 do
  @moduledoc false
  use Ecto.Migration

  # Pins version 1; `down` leaves the tables alone so the test can clean up.
  def up, do: Kathikon.Storage.Ecto.Migration.up(version: 1)
  def down, do: :ok
end

defmodule Kathikon.Test.EctoMigrationBadVersion do
  @moduledoc false
  use Ecto.Migration

  def up, do: Kathikon.Storage.Ecto.Migration.up(version: 99)
  def down, do: :ok
end

defmodule Kathikon.Storage.EctoTest do
  use ExUnit.Case, async: false

  alias Kathikon.{Config, Job, Storage, Unique}
  alias Kathikon.Storage.Ecto, as: EctoStorage
  alias Kathikon.Test.EctoSupport
  alias Kathikon.Workers.SuccessWorker

  @moduletag :ecto
  # Drops tables and holds row locks, so it cannot share a database with live dispatchers.
  @moduletag :ecto_isolated

  setup do
    EctoStorage.setup()
    EctoStorage.clear_jobs!()
    Storage.set_test_backend!(EctoStorage)
    :ok
  end

  defp prepare(job) do
    unique = Unique.resolve(SuccessWorker, unique: [period: 60])
    elem(Unique.prepare(job, unique), 1)
  end

  describe "configuration" do
    test "repo!/0 raises a helpful error when no repo is configured" do
      previous = Application.get_env(:kathikon, :repo)
      Application.delete_env(:kathikon, :repo)
      on_exit(fn -> Application.put_env(:kathikon, :repo, previous) end)

      assert_raise ArgumentError, ~r/config :kathikon, repo: MyApp.Repo/, fn ->
        Config.repo!()
      end

      assert Config.repo() == nil
    end

    test "repo!/0 returns the configured repo" do
      assert Config.repo!() == EctoSupport.repo()
      assert Config.repo() == EctoSupport.repo()
    end

    test "autostart? is on unless disabled" do
      previous = Application.get_env(:kathikon, :autostart, :unset)

      on_exit(fn ->
        if previous == :unset,
          do: Application.delete_env(:kathikon, :autostart),
          else: Application.put_env(:kathikon, :autostart, previous)
      end)

      Application.delete_env(:kathikon, :autostart)
      assert Config.autostart?()

      Application.put_env(:kathikon, :autostart, false)
      refute Config.autostart?()
    end

    test "Kathikon.child_spec/1 supervises the runtime" do
      assert %{id: Kathikon, type: :supervisor, start: {Kathikon.Runtime, :start_link, [[]]}} =
               Kathikon.child_spec([])
    end
  end

  describe "setup" do
    test "reports missing tables with the migration to run" do
      EctoSupport.query!("ALTER TABLE kathikon_jobs RENAME TO kathikon_jobs_hidden")

      try do
        error = assert_raise RuntimeError, fn -> EctoStorage.setup() end
        assert error.message =~ "Kathikon.Storage.Ecto.Migration.up/0"
      after
        EctoSupport.query!("ALTER TABLE kathikon_jobs_hidden RENAME TO kathikon_jobs")
      end
    end

    test "reports a repo that is not running" do
      previous = Application.get_env(:kathikon, :repo)
      Application.put_env(:kathikon, :repo, Kathikon.NotARunningRepo)
      on_exit(fn -> Application.put_env(:kathikon, :repo, previous) end)

      error = assert_raise ArgumentError, fn -> EctoStorage.setup() end
      assert error.message =~ "autostart: false"
    end

    test "reset!/0 empties every table and keeps the schema" do
      {:ok, job} = Storage.insert(Job.build(SuccessWorker, %{}, []))
      assert {:ok, _} = Storage.fetch(job.id)

      assert :ok = EctoStorage.reset!()
      assert {:error, :not_found} = Storage.fetch(job.id)
      assert :ok = EctoStorage.setup()
    end
  end

  describe "migration" do
    test "down drops the tables and up recreates them" do
      run = fn direction ->
        Ecto.Migrator.run(EctoSupport.repo(), [{1, Kathikon.Test.EctoMigration}], direction,
          all: true,
          log: false
        )
      end

      assert [1] = run.(:down)

      assert {:error, _} = EctoSupport.query("SELECT 1 FROM kathikon_jobs")

      assert [1] = run.(:up)
      assert {:ok, _} = EctoSupport.query("SELECT 1 FROM kathikon_jobs")
      assert {:ok, _} = EctoSupport.query("SELECT 1 FROM kathikon_history")
      assert {:ok, _} = EctoSupport.query("SELECT 1 FROM kathikon_batches")
      assert {:ok, _} = EctoSupport.query("SELECT 1 FROM kathikon_schedules")
    end

    test "creates the claim and uniqueness indexes" do
      names = EctoSupport.index_names("kathikon_jobs")
      assert "kathikon_jobs_claim_index" in names
      assert "kathikon_jobs_unique_index" in names
    end
  end

  describe "schema versions" do
    alias Kathikon.Storage.Ecto.Migration

    defp migrate(migrations, direction) do
      Ecto.Migrator.run(EctoSupport.repo(), migrations, direction, all: true, log: false)
    end

    test "the migration records the current version" do
      assert Migration.migrated_version(EctoSupport.repo()) == Migration.current_version()

      assert %{rows: [["1"]]} =
               EctoSupport.query!("SELECT value FROM kathikon_meta WHERE name = 'version'")
    end

    test "down to version 1 drops the version, and a pinned up brings it back" do
      assert [1] = migrate([{1, Kathikon.Test.EctoMigration}], :down)
      assert Migration.migrated_version(EctoSupport.repo()) == 0

      assert [2] = migrate([{2, Kathikon.Test.EctoMigrationPinnedV1}], :up)
      assert Migration.migrated_version(EctoSupport.repo()) == 1
      assert {:ok, _} = EctoSupport.query("SELECT 1 FROM kathikon_jobs")
    after
      migrate([{2, Kathikon.Test.EctoMigrationPinnedV1}], :down)
      migrate([{1, Kathikon.Test.EctoMigration}], :up)
    end

    test "up does nothing when the stored version is already reached" do
      {:ok, job} = Storage.insert(Job.build(SuccessWorker, %{}, []))

      assert [2] = migrate([{2, Kathikon.Test.EctoMigrationPinnedV1}], :up)
      assert {:ok, _} = Storage.fetch(job.id)
    after
      migrate([{2, Kathikon.Test.EctoMigrationPinnedV1}], :down)
    end

    test "up rejects a version this release does not have" do
      error =
        assert_raise ArgumentError, fn ->
          migrate([{3, Kathikon.Test.EctoMigrationBadVersion}], :up)
        end

      assert error.message =~ "from 1 to 1"
      assert Migration.migrated_version(EctoSupport.repo()) == 1
    end

    test "setup refuses a schema whose version is not recorded" do
      EctoSupport.query!("DELETE FROM kathikon_meta WHERE name = 'version'")

      try do
        error = assert_raise RuntimeError, fn -> EctoStorage.setup() end
        assert error.message =~ "schema version is not recorded"
        assert error.message =~ "Kathikon.Storage.Ecto.Migration.up/0"
      after
        EctoSupport.query!("INSERT INTO kathikon_meta (name, value) VALUES ('version', '1')")
      end
    end

    test "setup accepts a schema newer than this release" do
      EctoSupport.query!("UPDATE kathikon_meta SET value = '2' WHERE name = 'version'")

      try do
        assert :ok = EctoStorage.setup()
      after
        EctoSupport.query!("UPDATE kathikon_meta SET value = '1' WHERE name = 'version'")
      end
    end

    test "write_schedule fills the last_fired_at column" do
      fired_at = ~U[2026-11-30 10:15:00.123456Z]

      {:ok, _} =
        EctoStorage.write_schedule(%{
          id: "schedule-column-test",
          worker: SuccessWorker,
          args: %{},
          cron: "* * * * *",
          queue: :default,
          opts: [],
          last_fired_at: fired_at
        })

      %{rows: [[stored]]} =
        EctoSupport.query!(
          "SELECT last_fired_at FROM kathikon_schedules WHERE id = 'schedule-column-test'"
        )

      assert stored |> to_datetime() |> DateTime.compare(fired_at) == :eq
    end
  end

  # SQLite returns timestamps as ISO 8601 text, PostgreSQL and MySQL as
  # `NaiveDateTime` or `DateTime`.
  defp to_datetime(%DateTime{} = value), do: value
  defp to_datetime(%NaiveDateTime{} = value), do: DateTime.from_naive!(value, "Etc/UTC")

  defp to_datetime(value) when is_binary(value) do
    case DateTime.from_iso8601(value) do
      {:ok, datetime, _offset} -> datetime
      _ -> value |> NaiveDateTime.from_iso8601!() |> DateTime.from_naive!("Etc/UTC")
    end
  end

  describe "bulk insert" do
    test "inserts more rows than fit in one statement" do
      jobs = for n <- 1..4_500, do: Job.build(SuccessWorker, %{"n" => n}, [])

      assert {:ok, %{ids: ids, errors: []}} = Storage.insert_jobs(jobs, chunk_size: 5_000)
      assert length(ids) == 4_500
      assert {:ok, %{total: 4_500}} = Storage.list_jobs_page(limit: 1)
    end

    test "rejects a non-positive chunk size" do
      assert {:error, _} = Storage.insert_jobs([Job.build(SuccessWorker, %{}, [])], chunk_size: 0)
    end

    test "overlapping unique chunks inserted concurrently neither deadlock nor duplicate" do
      keys = for k <- 1..20, do: %{"k" => k}

      insert_all = fn order ->
        jobs = Enum.map(order, &Job.build(SuccessWorker, &1, []))

        EctoStorage.insert_jobs(jobs, unique_opts: Enum.map(jobs, &prepare/1), chunk_size: 20)
      end

      results =
        [keys, Enum.reverse(keys), Enum.shuffle(keys), Enum.shuffle(keys)]
        |> Task.async_stream(insert_all, timeout: 30_000)
        |> Enum.map(fn {:ok, result} -> result end)

      assert Enum.all?(results, &match?({:ok, %{errors: []}}, &1))
      assert length(Storage.all()) == 20
    end
  end

  describe "locking" do
    test "unique inserts of different jobs do not block each other" do
      tasks =
        for k <- 1..10 do
          Task.async(fn ->
            job = Job.build(SuccessWorker, %{"k" => k}, [])
            EctoStorage.insert_unique(job, prepare(job))
          end)
        end

      assert Enum.all?(Task.await_many(tasks, 15_000), &match?({:ok, _}, &1))
      assert length(Storage.all()) == 10
    end

    test "concurrent claimers receive disjoint jobs" do
      for n <- 1..60 do
        {:ok, _} = Storage.insert(Job.build(SuccessWorker, %{"n" => n}, queue: :disjoint))
      end

      claimant = %{node: node(), pid: "t", claimed_at: DateTime.utc_now(), dispatcher_id: self()}

      ids =
        1..6
        |> Enum.map(fn _ ->
          Task.async(fn -> EctoStorage.claim_available_jobs(:disjoint, 20, claimant) end)
        end)
        |> Task.await_many(30_000)
        |> Enum.flat_map(fn {:ok, jobs} -> Enum.map(jobs, & &1.id) end)

      assert length(ids) == 60
      assert length(Enum.uniq(ids)) == 60
    end

    @tag :row_locks
    test "a claim skips rows another transaction holds locked" do
      {:ok, held} = Storage.insert(Job.build(SuccessWorker, %{"held" => true}, priority: 9))
      {:ok, free} = Storage.insert(Job.build(SuccessWorker, %{"held" => false}, []))
      parent = self()

      locker =
        Task.async(fn ->
          EctoSupport.repo().transaction(fn ->
            EctoSupport.query!("SELECT id FROM kathikon_jobs WHERE id = $1 FOR UPDATE", [held.id])
            send(parent, :locked)

            receive do
              :release -> :ok
            end
          end)
        end)

      assert_receive :locked, 5_000

      claimant = %{node: node(), pid: "t", claimed_at: DateTime.utc_now(), dispatcher_id: self()}
      assert {:ok, [claimed]} = EctoStorage.claim_available_jobs(:default, 5, claimant)
      assert claimed.id == free.id

      send(locker.pid, :release)
      assert {:ok, :ok} = Task.await(locker)
    end
  end

  describe "timestamps" do
    # SQLite stores timestamps as ISO 8601 text and compares them as text, which is
    # only correct while every value has six fractional digits. A whole second
    # written as `...:00Z` would sort after `...:00.000005Z`.
    test "a claim orders jobs whose times differ only in microseconds" do
      on_second = ~U[2026-01-01 00:00:00Z]
      later = DateTime.add(on_second, 5, :microsecond)
      build = fn at -> %{Job.build(SuccessWorker, %{}, queue: :usec) | available_at: at} end

      # Inserted first, so insertion order alone would claim it first.
      second = build.(later)
      first = build.(on_second)
      assert {:ok, %{errors: []}} = Storage.insert_jobs([second, first])

      claimant = %{node: node(), pid: "t", claimed_at: DateTime.utc_now(), dispatcher_id: self()}
      assert {:ok, [claimed]} = EctoStorage.claim_available_jobs(:usec, 1, claimant)
      assert claimed.id == first.id

      if EctoSupport.adapter() == :sqlite do
        %{rows: rows} =
          EctoSupport.repo().query!("SELECT available_at FROM kathikon_jobs WHERE queue = 'usec'")

        assert rows |> Enum.map(fn [text] -> byte_size(text) end) |> Enum.uniq() |> length() == 1
      end
    end
  end

  describe "unique fingerprint lifetime" do
    @retention_ms :timer.hours(1)

    setup do
      previous = Application.fetch_env(:kathikon, :retention_period)
      Application.put_env(:kathikon, :retention_period, @retention_ms)

      on_exit(fn ->
        case previous do
          {:ok, value} -> Application.put_env(:kathikon, :retention_period, value)
          :error -> Application.delete_env(:kathikon, :retention_period)
        end
      end)
    end

    defp insert_unique!(args, unique_opts) do
      job = Job.build(SuccessWorker, args, [])
      unique = Unique.resolve(SuccessWorker, unique: unique_opts)
      {:ok, inserted} = EctoStorage.insert_unique(job, elem(Unique.prepare(job, unique), 1))
      inserted
    end

    # Moves a job to `state` with `failed_at` `seconds_ago` in the past.
    defp give_up!(job, state, seconds_ago) do
      {:ok, current} = Storage.fetch(job.id)
      failed_at = DateTime.add(DateTime.utc_now(), -seconds_ago, :second)
      {:ok, _} = Storage.update(%{current | state: state, failed_at: failed_at})
      failed_at
    end

    defp row(id) do
      sql = "SELECT unique_fingerprint, finished_at FROM kathikon_jobs WHERE id = $1"
      %{rows: [[fingerprint, finished_at]]} = EctoSupport.query!(sql, [id])
      {fingerprint, finished_at}
    end

    test "finished_at of a failed or dead job is its failure time" do
      job = insert_unique!(%{"k" => 1}, period: 60)
      failed_at = give_up!(job, :dead, 600)

      {_fingerprint, finished_at} = row(job.id)

      assert NaiveDateTime.compare(
               EctoSupport.to_naive(finished_at),
               DateTime.to_naive(failed_at)
             ) ==
               :eq
    end

    test "clear_unique_index/1 frees the fingerprint of old failed and dead jobs and keeps the jobs" do
      old_failed = insert_unique!(%{"k" => 2}, period: 60)
      old_dead = insert_unique!(%{"k" => 3}, period: 60)
      recent_dead = insert_unique!(%{"k" => 4}, period: 60)
      live = insert_unique!(%{"k" => 5}, period: 60)

      give_up!(old_failed, :failed, 7200)
      give_up!(old_dead, :dead, 7200)
      give_up!(recent_dead, :dead, 10)

      cutoff = DateTime.add(DateTime.utc_now(), -3600, :second)
      assert EctoStorage.clear_unique_index(cutoff) == 2

      assert {nil, _} = row(old_failed.id)
      assert {nil, _} = row(old_dead.id)
      assert {fingerprint, _} = row(recent_dead.id)
      assert is_binary(fingerprint)
      assert {fingerprint, _} = row(live.id)
      assert is_binary(fingerprint)

      for job <- [old_failed, old_dead, recent_dead, live] do
        assert {:ok, _} = Storage.fetch(job.id)
      end

      # Nothing left to clear.
      assert EctoStorage.clear_unique_index(cutoff) == 0
    end

    test "an insert drops the fingerprint of a dead job older than the retention period" do
      unique = [period: :infinity, states: [:dead]]
      first = insert_unique!(%{"k" => 6}, unique)
      give_up!(first, :dead, 7200)

      second = insert_unique!(%{"k" => 6}, unique)

      assert second.id != first.id
      assert {nil, _} = row(first.id)
      assert {fingerprint, _} = row(second.id)
      assert is_binary(fingerprint)
    end

    test "a dead job inside the retention period still blocks a matching insert" do
      unique = [period: :infinity, states: [:dead]]
      first = insert_unique!(%{"k" => 7}, unique)
      give_up!(first, :dead, 10)

      assert insert_unique!(%{"k" => 7}, unique).id == first.id
      assert {fingerprint, _} = row(first.id)
      assert is_binary(fingerprint)
    end
  end
end
