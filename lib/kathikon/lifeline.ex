defmodule Kathikon.Lifeline do
  @moduledoc """
  A reserved module for recovering orphaned jobs. It is not implemented.

  The planned lifeline process will find jobs that stay `:claimed` or `:running`
  after the node that claimed them died, and return them to `:retryable` so
  another node can run them. It depends on leases and worker ownership, which are
  planned for a later release. Today no process recovers such jobs: they keep
  their state until you cancel, discard or retry them by hand.

  `start_link/1` only returns `{:error, :not_implemented}`. Nothing in the
  supervision tree calls it.

  ## Examples

      iex> Kathikon.Lifeline.start_link()
      {:error, :not_implemented}
  """

  @doc """
  Would start the lifeline process. It returns an error.

  ## Arguments

    * `opts` - a keyword list. It is ignored.

  ## Returns

  Always `{:error, :not_implemented}`.

  ## Examples

      iex> Kathikon.Lifeline.start_link(interval: 5_000)
      {:error, :not_implemented}
  """
  @spec start_link(keyword()) :: {:error, :not_implemented}
  def start_link(_opts \\ []) do
    {:error, :not_implemented}
  end
end
