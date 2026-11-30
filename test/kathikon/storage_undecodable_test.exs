defmodule Kathikon.Storage.UndecodableTest do
  # The node-local set of jobs this node cannot decode. It is one table for the
  # whole node, so these tests do not run concurrently with others.
  use ExUnit.Case, async: false

  alias Kathikon.Storage.Undecodable

  setup do
    Undecodable.clear()
    on_exit(&Undecodable.clear/0)
  end

  test "remembers an id once and lists it for its queue only" do
    assert Undecodable.remember("job-1", "media")
    refute Undecodable.remember("job-1", "media")

    assert Undecodable.skip_ids("media") == ["job-1"]
    assert Undecodable.skip_ids("default") == []
  end

  test "clear forgets every id" do
    assert Undecodable.remember("job-1", "media")
    assert :ok = Undecodable.clear()
    assert Undecodable.skip_ids("media") == []
    assert Undecodable.remember("job-1", "media")
  end

  test "keeps at most 1,000 ids and still reports new ones" do
    for n <- 1..1_000, do: Undecodable.remember("job-#{n}", "bulk")

    assert Undecodable.remember("job-extra", "bulk")
    refute "job-extra" in Undecodable.skip_ids("bulk")
    assert length(Undecodable.skip_ids("bulk")) == 1_000
  end
end
