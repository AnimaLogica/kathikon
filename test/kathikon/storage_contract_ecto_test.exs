defmodule Kathikon.StorageContractEctoTest do
  use Kathikon.StorageContract, backend: Kathikon.Storage.Ecto, tags: [:ecto]
end
