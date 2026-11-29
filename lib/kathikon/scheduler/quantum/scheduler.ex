defmodule Kathikon.Scheduler.Quantum.Scheduler do
  @moduledoc ~S"""
  Contract for the module that `Kathikon.Scheduler.Quantum` talks to.

  `Kathikon.Scheduler.Quantum` does not call Quantum directly. It calls the
  module named by

      config :kathikon, quantum_scheduler: MyApp.KathikonScheduler

  The callbacks below are the functions it uses. A module that only does
  `use Quantum, otp_app: :my_app` does not satisfy this contract as it is: it
  defines `add_job/2` as `add_job(server, job)`, has no `fetch_job/1` or
  `update_job/2`, and expects atom job names and `Quantum.Job` structs.
  Wrap your Quantum scheduler in a module that implements this behaviour. The
  adapter also accepts test doubles, for example a Mox mock of this behaviour.

  Only `c:add_job/2`, `c:delete_job/1` and `c:jobs/0` are required for the
  adapter to work. It falls back to `c:jobs/0` when the module does not export
  `fetch_job/1`, and `Kathikon.Scheduler.update_schedule/2` returns
  `{:error, :not_supported}` when the module does not export `update_job/2`.
  The behaviour still lists all five callbacks, so implement all of them to
  avoid compiler warnings.

  ## Example

  This module adapts a Quantum scheduler (`MyApp.Cron`). The adapter hands it
  string job names such as `"kathikon_MyApp.DigestWorker_12"`, so it converts
  names to atoms, which Quantum requires. Cron expressions are interpreted in
  the Kathikon timezone. The job maps carry Quantum's own schedule, a
  `Crontab.CronExpression` struct, as `:schedule`.

      defmodule MyApp.Cron do
        use Quantum, otp_app: :my_app
      end

      defmodule MyApp.KathikonScheduler do
        @behaviour Kathikon.Scheduler.Quantum.Scheduler

        alias Crontab.CronExpression.Parser

        @impl true
        def add_job(name, opts) do
          job =
            MyApp.Cron.new_job(
              name: to_name(name),
              schedule: parse(opts[:schedule]),
              task: opts[:task],
              run_strategy: opts[:run_strategy],
              timezone: Kathikon.Config.timezone()
            )

          :ok = MyApp.Cron.add_job(job)
          {:ok, job.name}
        end

        @impl true
        def delete_job(name), do: MyApp.Cron.delete_job(to_name(name))

        @impl true
        def fetch_job(name) do
          case MyApp.Cron.find_job(to_name(name)) do
            nil -> {:error, :not_found}
            job -> {:ok, to_map(job)}
          end
        end

        @impl true
        def update_job(name, opts) do
          case MyApp.Cron.find_job(to_name(name)) do
            nil ->
              {:error, :not_found}

            job ->
              job = Quantum.Job.set_schedule(job, parse(opts[:schedule]))
              :ok = MyApp.Cron.add_job(job)
              {:ok, to_map(job)}
          end
        end

        @impl true
        def jobs, do: for({_name, job} <- MyApp.Cron.jobs(), do: to_map(job))

        defp parse(expression), do: expression |> Kathikon.Cron.expand() |> Parser.parse!()

        defp to_map(job) do
          %{name: job.name, schedule: job.schedule, state: job.state}
        end

        defp to_name(name) when is_binary(name), do: String.to_atom(name)
        defp to_name(name), do: name
      end

  Start `MyApp.Cron` in the supervision tree like any Quantum scheduler.
  """

  @doc """
  Adds a recurring job, or replaces the job with the same name.

  ## Arguments

    * `name` - the job name. The adapter passes the `:name` option of
      `Kathikon.Scheduler.Quantum.schedule_recurring/3`, or a generated string.
    * `opts` - keyword list with three keys:
      * `:schedule` - the cron expression string, already validated.
      * `:task` - an `{module, function, args}` tuple. Quantum must call it
        when the schedule fires. It inserts a Kathikon job.
      * `:run_strategy` - the module `Quantum.RunStrategy.Local`, so the task
        runs on one node.

  ## Returns

  `{:ok, term}` or `{:error, reason}`. The adapter returns `{:ok, name}` to the
  caller for an `:ok` tuple, passes `{:error, reason}` through, and wraps any
  other value as `{:ok, value}`.

  ## Example

      {:ok, :digest} =
        MyApp.KathikonScheduler.add_job(:digest,
          schedule: "0 9 * * *",
          task: {Kathikon.Scheduler.Quantum, :enqueue, [MyApp.DigestWorker, %{}, []]},
          run_strategy: Quantum.RunStrategy.Local
        )
  """
  @callback add_job(name :: term(), opts :: keyword()) :: term()

  @doc """
  Removes a job by name.

  The adapter ignores the return value and always reports `:ok`, so an unknown
  name is not an error.

  ## Arguments

    * `name` - the job name.

  ## Returns

  `:ok`, or `{:error, reason}` which the adapter ignores.

  ## Example

      :ok = MyApp.KathikonScheduler.delete_job(:digest)
  """
  @callback delete_job(name :: term()) :: :ok | {:error, term()}

  @doc """
  Returns one job.

  Optional in practice: when the module does not export `fetch_job/1`, the
  adapter looks the job up in `c:jobs/0` by name.

  ## Arguments

    * `name` - the job name.

  ## Returns

    * `{:ok, job}` where `job` is a map with the keys `:name`, `:schedule` and
      `:state`. The adapter turns it into `%{id: name, cron: schedule, state: state}`.
    * `{:error, :not_found}` when there is no such job. The adapter returns any
      `{:error, reason}` unchanged.

  ## Example

      {:ok, %{name: :digest, schedule: "0 9 * * *", state: :active}} =
        MyApp.KathikonScheduler.fetch_job(:digest)
  """
  @callback fetch_job(name :: term()) :: {:ok, map()} | {:error, term()}

  @doc """
  Changes the schedule of an existing job.

  Optional in practice: when the module does not export `update_job/2`, the
  adapter returns `{:error, :not_supported}`.

  ## Arguments

    * `name` - the job name.
    * `opts` - keyword list with `:schedule`, the new cron expression string,
      already validated.

  ## Returns

    * `{:ok, job}` where `job` is a map with the keys `:name`, `:schedule` and
      `:state`.
    * `{:error, reason}`, for example `{:error, :not_found}`. The adapter returns
      it unchanged.

  ## Example

      {:ok, %{schedule: "0 10 * * *"}} =
        MyApp.KathikonScheduler.update_job(:digest, schedule: "0 10 * * *")
  """
  @callback update_job(name :: term(), opts :: keyword()) :: {:ok, map()} | {:error, term()}

  @doc """
  Lists all jobs.

  ## Returns

  A list of maps, each with the keys `:name`, `:schedule` and `:state`.

  ## Example

      [%{name: :digest, schedule: "0 9 * * *", state: :active}] =
        MyApp.KathikonScheduler.jobs()
  """
  @callback jobs() :: [map()]
end
