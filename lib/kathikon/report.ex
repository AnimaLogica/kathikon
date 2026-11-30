defmodule Kathikon.Report do
  @moduledoc """
  Reporting helpers for queue and job observability.

  Each function reads every job from the storage backend (`Kathikon.Storage`)
  and aggregates in memory. This works on both the Mnesia and Ecto backends and
  suits development and moderate job volumes. Do not call these functions in a
  hot path on a large table. See `docs/reporting.md`.

  The functions take an `opts` keyword list for forward compatibility. Only
  `dead_letter_summary/1` reads an option (`:queue`). The others ignore `opts`.

  `Kathikon.Dashboard.queue_summary/1` builds on `queue_summary/1` and adds
  UI-oriented counts.

  ## Examples

      iex> {:ok, _job} = Kathikon.insert(MyApp.ReportWorker, %{})
      iex> {:ok, counts} = Kathikon.Report.job_counts()
      iex> counts
      %{available: 1}
      iex> {:ok, queues} = Kathikon.Report.queue_summary()
      iex> Enum.map(queues, & &1.queue)
      [:default, :integration, :priority]
      iex> {:ok, %{count: 0, jobs: []}} = Kathikon.Report.dead_letter_summary()
  """

  alias Kathikon.{Config, Job, Storage}

  @typedoc """
  The job counts of one queue, as a map from job state to the number of jobs in
  that state. States with no jobs are absent.

  Example: `%{available: 2, completed: 10}`.
  """
  @type counts :: %{atom() => non_neg_integer()}

  @typedoc """
  A row of `queue_summary/1`.

    * `:queue`: the queue name.
    * `:paused`: `true` when the queue is paused on this node.
    * `:counts`: see `t:counts/0`.

  Example: `%{queue: :default, paused: false, counts: %{available: 2, completed: 10}}`.
  """
  @type queue_row :: %{queue: atom(), paused: boolean(), counts: counts()}

  @typedoc """
  A row of `failure_summary/1`.

    * `:worker`: the worker module.
    * `:count`: number of jobs of that worker in a failure state.
    * `:last_error`: the `:last_error` of the last such job in storage order, or `nil`.
      Storage order is not chronological, so this is not always the newest error.

  Example: `%{worker: MyApp.FlakyWorker, count: 3, last_error: ":timeout"}`.
  """
  @type failure_row :: %{worker: module(), count: pos_integer(), last_error: term()}

  @typedoc """
  The result of `dead_letter_summary/1`.

    * `:count`: number of dead jobs.
    * `:jobs`: the dead jobs as maps from `Kathikon.Job.to_map/1`. These carry every
      `t:Kathikon.Job.t/0` field plus `:attempt`.

  Example: `%{count: 0, jobs: []}`.
  """
  @type dead_letter_summary :: %{count: non_neg_integer(), jobs: [map()]}

  @typedoc """
  A row of `throughput/1`.

    * `:queue`: the queue name.
    * `:completed`: number of `:completed` jobs in that queue.

  Example: `%{queue: :default, completed: 42}`.
  """
  @type throughput_row :: %{queue: atom(), completed: pos_integer()}

  @typedoc """
  The result of `latency/1`.

    * `:samples`: number of completed jobs that have both `:started_at` and `:completed_at`.
    * `:average_microseconds`: mean runtime in microseconds. A float, or the integer `0`
      when there are no samples.

  Example: `%{samples: 4, average_microseconds: 1520.5}`.
  """
  @type latency :: %{samples: non_neg_integer(), average_microseconds: number()}

  @doc """
  Summarizes each configured queue with its pause flag and job counts by state.

  Only queues in `config :kathikon, :queues` appear, including those with no
  jobs. Jobs in other queues are not listed. Use `Kathikon.Dashboard.queue_summary/1`
  to include them.

  ## Arguments

    * `opts` - ignored. Reserved for future filtering.

  ## Returns

    * `{:ok, rows}` - a list of `t:queue_row/0`, one per configured queue, in
      configuration order.
    * `{:error, reason}` - the storage backend failed to list jobs.

  ## Examples

      iex> {:ok, _job} = Kathikon.insert(MyApp.EmailWorker, %{"to" => "a@example.com"})
      iex> {:ok, summaries} = Kathikon.Report.queue_summary()
      iex> default = Enum.find(summaries, &(&1.queue == :default))
      iex> default.counts
      %{available: 1}
      iex> Enum.find(summaries, &(&1.queue == :priority)).counts
      %{}
  """
  @spec queue_summary(keyword()) :: {:ok, [queue_row()]} | {:error, term()}
  def queue_summary(_opts \\ []) do
    with {:ok, jobs} <- Storage.list_jobs([]) do
      summaries =
        Config.queue_names()
        |> Enum.map(fn queue ->
          queue_jobs = Enum.filter(jobs, &(&1.queue == queue))

          %{
            queue: queue,
            paused: Kathikon.QueueControl.paused?(queue),
            counts: count_by_state(queue_jobs)
          }
        end)

      {:ok, summaries}
    end
  end

  @doc """
  Returns job counts by state across all queues.

  ## Arguments

    * `opts` - ignored. Reserved for future filtering.

  ## Returns

    * `{:ok, counts}` - a `t:counts/0` map. Empty when storage holds no jobs.
    * `{:error, reason}` - the storage backend failed to list jobs.

  ## Examples

      iex> Kathikon.Report.job_counts()
      {:ok, %{}}
      iex> {:ok, _} = Kathikon.insert(MyApp.EmailWorker, %{})
      iex> {:ok, _} = Kathikon.insert(MyApp.EmailWorker, %{}, schedule_in: 3600)
      iex> Kathikon.Report.job_counts()
      {:ok, %{available: 1, scheduled: 1}}
  """
  @spec job_counts(keyword()) :: {:ok, counts()} | {:error, term()}
  def job_counts(_opts \\ []) do
    with {:ok, jobs} <- Storage.list_jobs([]) do
      {:ok, count_by_state(jobs)}
    end
  end

  @doc """
  Summarizes jobs in a failure state by worker module.

  Jobs in the `:failed`, `:dead`, `:retryable` and `:discarded` states count.
  Rows are sorted by `:count`, highest first.

  ## Arguments

    * `opts` - ignored. Reserved for future filtering.

  ## Returns

    * `{:ok, rows}` - a list of `t:failure_row/0`, empty when no job failed.
    * `{:error, reason}` - the storage backend failed to list jobs.

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.FlakyWorker, %{}, max_attempts: 1)
      iex> {:ok, _running} = Kathikon.claim(job.id)
      iex> {:ok, dead} = Kathikon.Storage.fail_job(job.id, :timeout, %{attempt: 1})
      iex> dead.state
      :dead
      iex> Kathikon.Report.failure_summary()
      {:ok, [%{worker: MyApp.FlakyWorker, count: 1, last_error: ":timeout"}]}
  """
  @spec failure_summary(keyword()) :: {:ok, [failure_row()]} | {:error, term()}
  def failure_summary(_opts \\ []) do
    with {:ok, jobs} <- Storage.list_jobs([]) do
      summary =
        jobs
        |> Enum.filter(&(&1.state in [:failed, :dead, :retryable, :discarded]))
        |> Enum.group_by(& &1.worker)
        |> Enum.map(fn {worker, worker_jobs} ->
          %{
            worker: worker,
            count: length(worker_jobs),
            last_error: List.last(worker_jobs).last_error
          }
        end)
        |> Enum.sort_by(& &1.count, :desc)

      {:ok, summary}
    end
  end

  @doc """
  Summarizes the dead-letter jobs (jobs in the `:dead` state).

  ## Arguments

    * `opts` - options, below.

  ## Options

    * `:queue` - only dead jobs of this queue (`atom()`). Default: all queues.

  ## Returns

    * `{:ok, summary}` - a `t:dead_letter_summary/0`.
    * `{:error, reason}` - the storage backend failed to list jobs.

  ## Examples

      iex> {:ok, job} = Kathikon.insert(MyApp.FlakyWorker, %{}, max_attempts: 1)
      iex> {:ok, _running} = Kathikon.claim(job.id)
      iex> {:ok, _dead} = Kathikon.Storage.fail_job(job.id, :timeout, %{attempt: 1})
      iex> {:ok, %{count: 1, jobs: [dead]}} = Kathikon.Report.dead_letter_summary()
      iex> {dead.id == job.id, dead.state, dead.attempt}
      {true, :dead, 1}
      iex> {:ok, %{count: 0}} = Kathikon.Report.dead_letter_summary(queue: :priority)
  """
  @spec dead_letter_summary(keyword()) :: {:ok, dead_letter_summary()} | {:error, term()}
  def dead_letter_summary(opts \\ []) do
    with {:ok, dead} <- Storage.list_dead_jobs(opts) do
      {:ok, %{count: length(dead), jobs: Enum.map(dead, &Job.to_map/1)}}
    end
  end

  @doc """
  Returns the number of completed jobs per queue.

  Queues without completed jobs are absent. The order of rows is not defined.
  The count covers jobs still in storage, so pruned jobs are not included.

  ## Arguments

    * `opts` - ignored. Reserved for future filtering.

  ## Returns

    * `{:ok, rows}` - a list of `t:throughput_row/0`.
    * `{:error, reason}` - the storage backend failed to list jobs.

  ## Examples

      iex> Kathikon.Report.throughput()
      {:ok, []}
      iex> {:ok, job} = Kathikon.insert(MyApp.ReportWorker, %{})
      iex> {:ok, _running} = Kathikon.claim(job.id)
      iex> {:ok, _done} = Kathikon.Storage.complete_job(job.id, :ok, %{attempt: 1})
      iex> Kathikon.Report.throughput()
      {:ok, [%{queue: :default, completed: 1}]}
  """
  @spec throughput(keyword()) :: {:ok, [throughput_row()]} | {:error, term()}
  def throughput(_opts \\ []) do
    with {:ok, jobs} <- Storage.list_jobs([]) do
      result =
        jobs
        |> Enum.filter(&(&1.state == :completed))
        |> Enum.group_by(& &1.queue)
        |> Enum.map(fn {queue, completed} -> %{queue: queue, completed: length(completed)} end)

      {:ok, result}
    end
  end

  @doc """
  Returns the average runtime of completed jobs, in microseconds.

  Runtime is `:completed_at` minus `:started_at`. Completed jobs without
  `:started_at` are skipped.

  ## Arguments

    * `opts` - ignored. Reserved for future filtering.

  ## Returns

    * `{:ok, latency}` - a `t:latency/0`. With no samples the average is `0`.
    * `{:error, reason}` - the storage backend failed to list jobs.

  ## Examples

      iex> Kathikon.Report.latency()
      {:ok, %{samples: 0, average_microseconds: 0}}
      iex> {:ok, job} = Kathikon.insert(MyApp.ReportWorker, %{})
      iex> {:ok, _running} = Kathikon.claim(job.id)
      iex> {:ok, _done} = Kathikon.Storage.complete_job(job.id, :ok, %{attempt: 1})
      iex> {:ok, %{samples: 1, average_microseconds: average}} = Kathikon.Report.latency()
      iex> average >= 0
      true
  """
  @spec latency(keyword()) :: {:ok, latency()} | {:error, term()}
  def latency(_opts \\ []) do
    with {:ok, jobs} <- Storage.list_jobs([]) do
      durations =
        jobs
        |> Enum.filter(fn job ->
          (job.state == :completed and job.started_at) && job.completed_at
        end)
        |> Enum.map(fn job ->
          DateTime.diff(job.completed_at, job.started_at, :microsecond)
        end)

      avg =
        case durations do
          [] -> 0
          list -> Enum.sum(list) / length(list)
        end

      {:ok, %{samples: length(durations), average_microseconds: avg}}
    end
  end

  @doc """
  Groups jobs by state and returns the number of jobs per state.

  The functions in this module use it to aggregate. It also works for custom
  reports over a list you filtered yourself.

  ## Arguments

    * `jobs` - a list of `t:Kathikon.Job.t/0`.

  ## Returns

  A `t:counts/0` map. An empty list gives `%{}`.

  ## Examples

      iex> {:ok, _} = Kathikon.insert(MyApp.EmailWorker, %{})
      iex> {:ok, _} = Kathikon.insert(MyApp.EmailWorker, %{})
      iex> Kathikon.all() |> Kathikon.Report.count_by_state()
      %{available: 2}
      iex> Kathikon.Report.count_by_state([])
      %{}
  """
  @spec count_by_state([Job.t()]) :: counts()
  def count_by_state(jobs) do
    jobs
    |> Enum.group_by(& &1.state)
    |> Enum.map(fn {state, list} -> {state, length(list)} end)
    |> Map.new()
  end
end
