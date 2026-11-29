defmodule Kathikon.Storage.Ecto.DialectTest do
  use ExUnit.Case, async: true

  alias Kathikon.Storage.Ecto.Dialect
  alias Kathikon.Test.EctoSupport

  @moduletag :ecto

  defmodule UnsupportedRepo do
    @moduledoc false
    def __adapter__, do: Ecto.Adapters.Tds
  end

  describe "for_repo/1" do
    test "maps each supported adapter to its dialect" do
      assert Dialect.for_repo(EctoSupport.repo()).name() == EctoSupport.adapter()
    end

    test "raises a helpful error for an adapter Kathikon does not support" do
      error = assert_raise ArgumentError, fn -> Dialect.for_repo(UnsupportedRepo) end

      assert error.message =~ "does not support Ecto.Adapters.Tds"
      assert error.message =~ "Ecto.Adapters.Postgres"
    end
  end

  describe "check_version/1" do
    test "accepts the server the suite runs against" do
      repo = EctoSupport.repo()
      assert Dialect.for_repo(repo).check_version(repo) == :ok
    end
  end

  describe "locks" do
    test "only SQLite goes without row locks" do
      dialect = Dialect.for_repo(EctoSupport.repo())

      if dialect.name() == :sqlite do
        assert dialect.claim_lock() == nil
        assert dialect.row_lock() == nil
      else
        assert dialect.claim_lock() == :skip_locked
        assert dialect.row_lock() == :update
      end
    end
  end
end
