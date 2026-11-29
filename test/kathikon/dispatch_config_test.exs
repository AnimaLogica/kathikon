defmodule Kathikon.DispatchConfigTest do
  use ExUnit.Case, async: false

  alias Kathikon.{Config, Queue, Storage, TestSupport}
  alias Kathikon.Workers.SuccessWorker

  @queue :enqueue_only

  setup do
    TestSupport.ensure_runtime!()
    Storage.clear_jobs!()
    TestSupport.stop_dispatcher(@queue)

    on_exit(fn ->
      Application.delete_env(:kathikon, :dispatch)
      TestSupport.stop_dispatcher(@queue)
      Storage.clear_jobs!()
    end)

    :ok
  end

  defp dispatcher_running?, do: Registry.lookup(Kathikon.Registry, {:dispatcher, @queue}) != []

  test "dispatch? is on unless disabled" do
    assert Config.dispatch?()

    Application.put_env(:kathikon, :dispatch, false)
    refute Config.dispatch?()
  end

  test "dispatch: false enqueues without starting a dispatcher" do
    Application.put_env(:kathikon, :dispatch, false)

    assert :ok = Queue.ensure_started(@queue)
    refute dispatcher_running?()

    assert {:ok, job} = Kathikon.insert(SuccessWorker, %{}, queue: @queue)
    refute dispatcher_running?()
    assert {:ok, %{state: :available}} = Kathikon.fetch(job.id)
  end

  test "dispatchers start again once dispatch is back on" do
    Application.put_env(:kathikon, :dispatch, false)
    assert :ok = Queue.ensure_started(@queue)
    refute dispatcher_running?()

    Application.delete_env(:kathikon, :dispatch)
    assert :ok = Queue.ensure_started(@queue)
    assert dispatcher_running?()
  end
end
