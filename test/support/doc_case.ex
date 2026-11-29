defmodule Kathikon.DocCase do
  @moduledoc false

  # Case template for doctest modules. Doctests run against the live Mnesia
  # runtime with every queue paused, so jobs a doc example inserts stay in the
  # state the example shows. Each test starts from empty tables.
  #
  #     defmodule Kathikon.Doctests.ConfigTest do
  #       use Kathikon.DocCase
  #       doctest Kathikon.Config
  #     end

  use ExUnit.CaseTemplate

  using do
    quote do
      @moduletag :doctest
    end
  end

  setup do
    Kathikon.TestSupport.ensure_runtime!()
    :ok = Kathikon.Storage.setup()
    :ok = Kathikon.Storage.clear_jobs!()

    queues = Kathikon.Config.queue_names()
    Enum.each(queues, &Kathikon.pause_queue/1)

    on_exit(fn ->
      Kathikon.Storage.clear_jobs!()
      Enum.each(queues, &Kathikon.resume_queue/1)
    end)

    :ok
  end
end
