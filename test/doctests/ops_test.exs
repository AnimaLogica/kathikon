defmodule Kathikon.Doctests.OpsTest do
  use Kathikon.DocCase

  doctest Kathikon.Batch
  doctest Kathikon.Report
  doctest Kathikon.Dashboard
  doctest Kathikon.Dashboard.RPC
  doctest Mix.Tasks.Kathikon.Ops

  # The page module exists only when phoenix_live_dashboard was loaded at compile time.
  if Code.ensure_loaded?(Kathikon.LiveDashboard.Page) do
    doctest Kathikon.LiveDashboard.Page
  end
end
