defmodule Kathikon.Doctests.CoreTest do
  use Kathikon.DocCase

  # Config doctests change the application environment. Restore it after each test.
  setup do
    # Other tests may leave the default logger attached.
    _ = :telemetry.detach("kathikon-default-logger")
    env = Application.get_all_env(:kathikon)

    on_exit(fn ->
      for {key, _value} <- Application.get_all_env(:kathikon), not Keyword.has_key?(env, key) do
        Application.delete_env(:kathikon, key)
      end

      for {key, value} <- env, do: Application.put_env(:kathikon, key, value)
    end)

    :ok
  end

  doctest Kathikon
  doctest Kathikon.Worker
  doctest Kathikon.Job
  doctest Kathikon.Job.StateMachine
  doctest Kathikon.Telemetry
  doctest Kathikon.Unique
  doctest Kathikon.Config
  doctest Kathikon.Lifeline
end

defmodule Kathikon.Doctests.CoreExamplesTest do
  # Runs the fenced examples of the core docs that doctests cannot reach:
  # callback examples in `Kathikon.Worker` and the `{module, function}` and
  # external-capture `:criteria` forms.
  use Kathikon.DocCase

  test "the FileImportWorker callback example handles each return" do
    {:ok, found} = Kathikon.insert(MyApp.FileImportWorker, %{"file" => "mix.exs"})
    {:ok, missing} = Kathikon.insert(MyApp.FileImportWorker, %{"file" => "no/such/file"})
    :ok = MyApp.QueueRunner.drain(:default)

    assert {:ok, %{state: :completed, result: %{"bytes" => bytes}}} = Kathikon.fetch(found.id)
    assert bytes > 0
    assert {:ok, %{state: :discarded, last_error: ":file_missing"}} = Kathikon.fetch(missing.id)
  end

  test "{module, function} and capture criteria hash the worker too" do
    {:ok, by_capture} = Kathikon.insert(MyApp.AvatarWorker, %{"user_id" => 1})
    {:ok, same} = Kathikon.insert(MyApp.AvatarWorker, %{"user_id" => 1, "extra" => true})
    {:ok, by_pair} = Kathikon.insert(MyApp.AvatarSyncWorker, %{"user_id" => 1})
    {:ok, other_user} = Kathikon.insert(MyApp.AvatarSyncWorker, %{"user_id" => 2})

    assert same.id == by_capture.id
    refute by_pair.id == by_capture.id
    refute other_user.id == by_pair.id
  end

  test "sleep, retry, discard and error reasons are recorded as documented" do
    {:ok, sleeper} = Kathikon.insert(MyApp.RateLimitedWorker, %{"user_id" => 0})
    {:ok, ok} = Kathikon.insert(MyApp.RateLimitedWorker, %{"user_id" => 1})
    {:ok, down} = Kathikon.insert(MyApp.WebhookWorker, %{"url" => "https://down.example"})
    {:ok, good} = Kathikon.insert(MyApp.WebhookWorker, %{"url" => "https://ok.example"})
    :ok = MyApp.QueueRunner.drain(:default)

    assert {:ok, %{state: :scheduled, attempts: 0, errors: []}} = Kathikon.fetch(sleeper.id)
    assert {:ok, %{state: :completed}} = Kathikon.fetch(ok.id)
    assert {:ok, %{state: :completed}} = Kathikon.fetch(good.id)
    assert {:ok, [%{attempt: 1, reason: ":econnrefused"}]} = Kathikon.errors(down.id)
  end

  test "the typedoc example structs are valid Kathikon.Job values" do
    job = %Kathikon.Job{
      id: "3f2a9c1e5b7d4e60a1c2d3e4f5061728",
      queue: :default,
      worker: MyApp.WelcomeEmailWorker,
      args: %{"to" => "ada@example.com"},
      state: :retryable,
      result: nil,
      error: ":smtp_down",
      last_error: ":smtp_down",
      parent_job_id: nil,
      batch_id: nil,
      rerun_of: nil,
      original_job_id: nil,
      claimant: nil,
      priority: 0,
      max_attempts: 5,
      attempts: 1,
      scheduled_at: ~U[2026-11-28 07:00:00.000000Z],
      available_at: ~U[2026-11-28 07:00:06.000000Z],
      inserted_at: ~U[2026-11-28 07:00:00.000000Z],
      claimed_at: nil,
      started_at: nil,
      completed_at: nil,
      failed_at: nil,
      discarded_at: nil,
      cancelled_at: nil,
      node: :nonode@nohost,
      errors: [%{attempt: 1, at: "2026-11-28T07:00:01.000000Z", reason: ":smtp_down"}],
      result_mode: :store
    }

    assert Kathikon.Job.to_map(job).attempt == 1
    assert Kathikon.Job.claimable?(job, ~U[2026-11-28 07:00:06.000000Z])
  end
end
