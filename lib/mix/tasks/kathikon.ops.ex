defmodule Mix.Tasks.Kathikon.Ops do
  @shortdoc "Inspect and control Kathikon queues and jobs"

  @moduledoc """
  Inspects and controls Kathikon queues and jobs from the command line.

  The task is a thin command-line front end for `Kathikon.Dashboard`. It calls
  that module in the current VM, or on another node through
  `Kathikon.Dashboard.RPC` when `--node` is given. It starts the application
  (`app.start`) on the node it runs on before every command.

      mix kathikon.ops COMMAND [ARGS] [OPTIONS]

  ## Commands

    * `summary` - one row per queue: available, executing, completed, retryable,
      cancelled and failed counts, total, and whether the queue is paused.
      See `Kathikon.Dashboard.queue_summary/1`.
    * `jobs` - a page of jobs, newest first: id, state, queue, worker, attempts
      and timestamp. Takes `--queue`, `--state`, `--tab`, `--limit` and `--offset`.
      See `Kathikon.Dashboard.list_jobs/1`.
    * `show JOB_ID` - prints one job and its history events. See
      `Kathikon.Dashboard.fetch_job/1`.
    * `pause` - pauses the queue named by `--queue`, or every queue with `--all`.
    * `resume` - resumes the queue named by `--queue`, or every queue with `--all`.
    * `cancel [JOB_ID]` - cancels one job, or without `JOB_ID` every cancellable job
      (`:scheduled`, `:available`, `:retryable`, `:claimed`) that matches `--queue`.
      See `Kathikon.Dashboard.cancel_job/2` and `Kathikon.Dashboard.cancel_jobs/1`.
    * `retry [JOB_ID]` - retries one job, or without `JOB_ID` the jobs that match
      the filters (default states `:retryable`, `:failed` and `:dead`).
      See `Kathikon.Dashboard.retry_job/2` and `Kathikon.Dashboard.retry_jobs/1`.
    * `rerun [JOB_ID]` - creates a linked rerun of one job, or without `JOB_ID` of
      the jobs that match the filters (default states `:dead` and `:failed`).
      See `Kathikon.Dashboard.rerun_job/2` and `Kathikon.Dashboard.rerun_jobs/1`.
    * `purge` - deletes the jobs that match the filters (default states `:completed`,
      `:cancelled` and `:discarded`). Takes no `JOB_ID`. See `Kathikon.Dashboard.purge_jobs/1`.
    * `prune` - asks the pruner on the node to run now. See `Kathikon.Dashboard.prune_now/0`.

  `cancel`, `retry`, `rerun` and `purge` without `JOB_ID` act on every job that
  matches. With no filter they act on all jobs in their default states.

  ## Options

    * `--node`, `-n NODE` - run the command on this node (for example `kathikon@10.0.0.5`)
      instead of the local VM. Without it the command runs locally.
    * `--queue`, `-q NAME` - limit `jobs`, `cancel`, `retry`, `rerun` and `purge` to this queue.
      For `pause` and `resume` it names the queue to change.
    * `--state`, `-s STATES` - one state or a comma-separated list, for example
      `completed` or `failed,dead`. Applies to `jobs`, `retry`, `rerun` and `purge`.
      Wins over `--tab`. `cancel` ignores it, since it always uses the cancellable states.
      An empty value matches every state in `retry`, `rerun` and `purge`.
    * `--tab NAME` - a dashboard tab: `available`, `executing`, `retryable`, `completed`,
      `cancelled`, `dead` or `discarded` (see `Kathikon.Dashboard.states_for_tab/1`).
      For `jobs`, an unknown tab raises. For `retry`, `rerun` and `purge`, an unknown
      tab matches every state, so check the name.
    * `--limit N` - page size for `jobs`. Non-negative integer. Default `50`.
    * `--offset N` - jobs to skip in `jobs`. Non-negative integer. Default `0`.
    * `--all` - with `pause` or `resume`, apply to every known queue.

  Queue, state and tab names are converted to atoms. Options the task does not
  know, and values that do not parse (for example `--limit abc`), are ignored.

  ## Output and errors

  Commands print plain text to standard output. `summary` and `jobs` print a table.
  `show` prints the job and one line per history event. A single-job command
  prints `ok JOB_ID state=STATE`. A bulk command prints `succeeded: N` and an
  `errors:` list with one `JOB_ID: reason` line per failure. `purge` prints
  `Purged N job(s)`. `pause`, `resume` and `prune` print `ok`.

  A task error raises `Mix.Error` (the exit status is 1): an unknown command, a
  missing `JOB_ID` for `show`, `pause` or `resume` without `--queue` or `--all`,
  a negative `--limit` or `--offset`, an unknown tab for `jobs`, and a failed single-job
  command. With `--node`, any `{:error, reason}` from the remote call raises, including
  errors the dashboard function itself returned, such as `:not_found`.
  Locally, `summary`, `jobs` and `show` print nothing when the dashboard returns
  an error, and `run/1` returns the error tuple.

  Running `mix kathikon.ops` with no command prints the usage and the command list to
  standard error.

  ## Remote use

  The local node must be named, and both nodes must use the same cookie:

      elixir --name ops@127.0.0.1 --cookie SECRET -S mix kathikon.ops --node kathikon@127.0.0.1 summary

  ## Examples

      mix kathikon.ops summary
      mix kathikon.ops jobs --queue default --state completed --limit 20
      mix kathikon.ops jobs --tab dead
      mix kathikon.ops show JOB_ID
      mix kathikon.ops pause --all
      mix kathikon.ops resume --queue emails
      mix kathikon.ops cancel JOB_ID
      mix kathikon.ops retry --queue emails
      mix kathikon.ops rerun JOB_ID
      mix kathikon.ops purge --queue default --state completed
      mix kathikon.ops prune
      mix kathikon.ops --node kathikon@host summary
  """

  use Mix.Task

  alias Kathikon.Dashboard
  alias Kathikon.Dashboard.RPC

  @doc """
  Runs one `mix kathikon.ops` command.

  Parses `args` as the command line (see the module documentation for the
  commands and options), starts the application, runs the command and prints
  its output to standard output.

  ## Arguments

    * `args` - the command line as a list of strings, for example
      `["jobs", "--queue", "default", "--limit", "10"]`. An empty list prints
      the usage to standard error.

  ## Returns

  The value of the last step of the command. It is `:ok` for most commands, a
  list of `:ok` for `summary`, and an `{:error, reason}` tuple when a local
  `summary`, `jobs` or `show` receives an error from `Kathikon.Dashboard`.
  Callers should not depend on it.

  ## Raises

  `Mix.Error` for the conditions listed under "Output and errors" in the module
  documentation.

  ## Examples

  The calls below capture the output with `ExUnit.CaptureIO`:

      iex> {:ok, job} = Kathikon.insert(MyApp.EmailWorker, %{"to" => "a@example.com"})
      iex> output = ExUnit.CaptureIO.capture_io(fn -> Mix.Tasks.Kathikon.Ops.run(["summary"]) end)
      iex> output =~ "Queue" and output =~ "default"
      true
      iex> output = ExUnit.CaptureIO.capture_io(fn -> Mix.Tasks.Kathikon.Ops.run(["jobs", "--queue", "default"]) end)
      iex> output =~ "out of 1" and output =~ job.id
      true
      iex> ExUnit.CaptureIO.capture_io(fn -> Mix.Tasks.Kathikon.Ops.run(["cancel", job.id]) end)
      "ok " <> job.id <> " state=cancelled\\n"
      iex> ExUnit.CaptureIO.capture_io(fn -> Mix.Tasks.Kathikon.Ops.run(["pause", "--queue", "default"]) end)
      "ok\\n"
      iex> ExUnit.CaptureIO.capture_io(fn -> Mix.Tasks.Kathikon.Ops.run(["purge", "--state", "cancelled"]) end)
      "Purged 1 job(s)\\n"

      iex> Mix.Tasks.Kathikon.Ops.run(["pause"])
      ** (Mix.Error) pass --queue NAME or --all

      iex> Mix.Tasks.Kathikon.Ops.run(["frobnicate"])
      ** (Mix.Error) unknown command "frobnicate"

      iex> ExUnit.CaptureIO.capture_io(:stderr, fn -> Mix.Tasks.Kathikon.Ops.run([]) end) =~ "usage: mix kathikon.ops"
      true
  """
  @spec run([String.t()]) :: term()
  @impl Mix.Task
  def run(args) do
    Mix.Task.run("app.start")

    {opts, argv, _} =
      OptionParser.parse(args,
        strict: [
          node: :string,
          queue: :string,
          state: :string,
          tab: :string,
          limit: :integer,
          offset: :integer,
          all: :boolean
        ],
        aliases: [n: :node, q: :queue, s: :state]
      )

    case argv do
      [] ->
        Mix.shell().error("usage: mix kathikon.ops COMMAND [options]")

        Mix.shell().error(
          "commands: summary, jobs, show, pause, resume, cancel, retry, rerun, purge, prune"
        )

      [command | rest] ->
        run_command(command, rest, opts)
    end
  end

  defp run_command(command, rest, opts) do
    dispatch_command(command, rest, remote_node(opts), opts)
  end

  defp dispatch_command("summary", _rest, node, _opts) do
    with {:ok, rows} <- rpc(node, :queue_summary, [[]]), do: print_summary(rows)
  end

  defp dispatch_command("jobs", _rest, node, opts) do
    list_opts = list_job_opts(opts)
    validate_pagination!(list_opts)

    with {:ok, page} <- rpc(node, :list_jobs, [list_opts]), do: print_jobs(page)
  end

  defp dispatch_command("show", rest, node, _opts) do
    case rest do
      [job_id | _] when is_binary(job_id) and job_id != "" ->
        with {:ok, detail} <- rpc(node, :fetch_job, [job_id]), do: print_job_detail(detail)

      _ ->
        Mix.raise("usage: mix kathikon.ops show JOB_ID")
    end
  end

  defp dispatch_command("pause", _rest, node, opts),
    do: run_queue_action(node, :pause_queue, opts)

  defp dispatch_command("resume", _rest, node, opts),
    do: run_queue_action(node, :resume_queue, opts)

  defp dispatch_command("cancel", rest, node, opts),
    do: run_job_or_bulk(rest, node, opts, :cancel_job, :cancel_jobs)

  defp dispatch_command("retry", rest, node, opts),
    do: run_job_or_bulk(rest, node, opts, :retry_job, :retry_jobs)

  defp dispatch_command("rerun", rest, node, opts),
    do: run_job_or_bulk(rest, node, opts, :rerun_job, :rerun_jobs)

  defp dispatch_command("purge", _rest, node, opts) do
    with {:ok, result} <- rpc(node, :purge_jobs, [filter_opts(opts)]) do
      IO.puts("Purged #{result.purged} job(s)")
      print_bulk_errors(Map.get(result, :errors, []))
    end
  end

  defp dispatch_command("prune", _rest, node, _opts) do
    rpc(node, :prune_now, []) |> print_result()
  end

  defp dispatch_command(command, _rest, _node, _opts) do
    Mix.raise("unknown command #{inspect(command)}")
  end

  defp run_job_or_bulk([job_id | _], node, _opts, single, _bulk) do
    rpc(node, single, [job_id]) |> print_result()
  end

  defp run_job_or_bulk([], node, opts, _single, bulk) do
    with {:ok, result} <- rpc(node, bulk, [filter_opts(opts)]), do: print_bulk(result)
  end

  defp run_queue_action(node, fun, opts) do
    cond do
      opts[:all] ->
        rpc(node, action_all(fun), []) |> print_result()

      queue = opts[:queue] ->
        rpc(node, fun, [parse_queue!(queue)]) |> print_result()

      true ->
        Mix.raise("pass --queue NAME or --all")
    end
  end

  defp action_all(:pause_queue), do: :pause_all
  defp action_all(:resume_queue), do: :resume_all

  defp list_job_opts(opts) do
    []
    |> maybe_put(:queue, parse_queue(opts[:queue]))
    |> maybe_put(:limit, opts[:limit])
    |> maybe_put(:offset, opts[:offset])
    |> maybe_put(:states, parse_states(opts))
    |> maybe_put(:tab, parse_tab(opts[:tab]))
  end

  defp filter_opts(opts) do
    []
    |> maybe_put(:queue, parse_queue(opts[:queue]))
    |> maybe_put(:states, parse_states(opts))
  end

  defp maybe_put(opts, _key, nil), do: opts
  defp maybe_put(opts, key, value), do: Keyword.put(opts, key, value)

  defp parse_queue(nil), do: nil
  defp parse_queue(queue), do: parse_queue!(queue)

  defp parse_queue!(queue) when is_binary(queue), do: String.to_atom(queue)

  defp parse_states(opts) do
    cond do
      states = opts[:state] ->
        states
        |> String.split(",", trim: true)
        |> Enum.map(&String.to_atom/1)

      tab = opts[:tab] ->
        Dashboard.states_for_tab(String.to_atom(tab))

      true ->
        nil
    end
  end

  defp parse_tab(nil), do: nil

  defp parse_tab(tab) do
    atom = String.to_atom(tab)

    if atom in Dashboard.state_tabs() do
      atom
    else
      Mix.raise(
        "unknown tab #{inspect(tab)} (expected one of #{inspect(Dashboard.state_tabs())})"
      )
    end
  end

  defp validate_pagination!(opts) do
    if limit = Keyword.get(opts, :limit), do: validate_non_negative!(limit, "--limit")
    if offset = Keyword.get(opts, :offset), do: validate_non_negative!(offset, "--offset")
    :ok
  end

  defp validate_non_negative!(value, flag) when value < 0 do
    Mix.raise("#{flag} must be non-negative")
  end

  defp validate_non_negative!(_value, _flag), do: :ok

  defp remote_node(opts) do
    case opts[:node] do
      nil -> nil
      name -> String.to_atom(name)
    end
  end

  defp rpc(node, fun, args) when not is_nil(node) do
    case RPC.call(node, fun, args) do
      {:error, _} = err ->
        Mix.raise("RPC #{inspect(fun)} on #{node} failed: #{inspect(elem(err, 1))}")

      other ->
        other
    end
  end

  defp rpc(nil, fun, args), do: apply(Dashboard, fun, args)

  defp print_summary(rows) do
    header =
      :io_lib.format(
        "~-16s ~8s ~8s ~10s ~9s ~9s ~7s ~7s ~6s",
        ["Queue", "Avail", "Exec", "Completed", "Retry", "Cancel", "Failed", "Total", "Pause"]
      )

    IO.puts(header)
    IO.puts(String.duplicate("-", 90))

    for row <- rows do
      u = Map.get(row, :ui_counts, %{})

      IO.puts(
        :io_lib.format(
          "~-16s ~8w ~8w ~10w ~9w ~9w ~7w ~7w ~6s",
          [
            row.queue,
            u[:available] || 0,
            u[:executing] || row.executing,
            u[:completed] || 0,
            u[:retryable] || 0,
            u[:cancelled] || 0,
            u[:failed] || row.failed,
            row.total,
            if(row.paused, do: "yes", else: "no")
          ]
        )
      )
    end
  end

  defp print_jobs(%{jobs: jobs, total: total, limit: limit, offset: offset}) do
    IO.puts("Showing #{length(jobs)} job(s) (offset #{offset}, limit #{limit}) out of #{total}")
    IO.puts("")

    header =
      :io_lib.format(
        "~-34s ~-12s ~-12s ~-28s ~8s ~22s",
        ["ID", "State", "Queue", "Worker", "Attempts", "Timestamp"]
      )

    IO.puts(header)
    IO.puts(String.duplicate("-", 120))

    for job <- jobs do
      IO.puts(
        :io_lib.format(
          "~-34s ~-12w ~-12w ~-28s ~8s ~22s",
          [
            job.id,
            job.state,
            job.queue,
            job.worker,
            job.attempts_label,
            format_timestamp(job.timestamp)
          ]
        )
      )
    end
  end

  defp print_job_detail(%{job: job, history: history}) do
    IO.puts("job:")
    IO.puts(inspect(job, pretty: true, limit: :infinity))
    IO.puts("")
    IO.puts("history events: #{length(history)}")
    Enum.each(history, fn event -> IO.puts(inspect(event)) end)
  end

  defp print_result(:ok), do: IO.puts("ok")

  defp print_result({:ok, job}) when is_map(job) do
    IO.puts("ok #{job.id} state=#{job.state}")
  end

  defp print_result({:ok, other}), do: IO.puts(inspect(other))

  defp print_result({:error, reason}), do: Mix.raise(inspect(reason))

  defp print_bulk(%{succeeded: n, errors: errors}) do
    IO.puts("succeeded: #{n}")
    print_bulk_errors(errors)
  end

  defp print_bulk_errors([]), do: :ok

  defp print_bulk_errors(errors) do
    IO.puts("errors:")
    Enum.each(errors, fn {id, reason} -> IO.puts("  #{id}: #{inspect(reason)}") end)
  end

  defp format_timestamp(nil), do: "-"

  defp format_timestamp(%DateTime{} = dt),
    do: dt |> DateTime.truncate(:second) |> DateTime.to_iso8601()
end
