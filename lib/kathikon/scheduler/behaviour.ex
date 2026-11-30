defmodule Kathikon.Scheduler.Behaviour do
  @moduledoc ~S"""
  Contract for scheduler adapters.

  `Kathikon.Scheduler` forwards every call to the module configured with

      config :kathikon, scheduler: MyApp.MemoryScheduler

  An adapter decides when a recurring schedule fires. Kathikon owns the durable
  work: an adapter creates jobs with `Kathikon.insert/3`, and Kathikon runs,
  retries, records and prunes them. Two adapters ship with Kathikon:
  `Kathikon.Scheduler.BuiltIn` (the default) and `Kathikon.Scheduler.Quantum`.

  The facade picks the callback from the options. A call with a `:cron` option
  goes to `c:schedule_recurring/3`, any other call goes to `c:schedule_once/3`.
  `Kathikon.Cron` uses the same callbacks for recurring schedules.

  ## Example adapter

  This adapter keeps recurring schedules in an `Agent` and creates jobs from
  `fire_due/1`, which the host application calls once a minute from its own
  timer. One-time jobs are plain delayed Kathikon jobs.

      defmodule MyApp.MemoryScheduler do
        @behaviour Kathikon.Scheduler.Behaviour

        use Agent

        alias Kathikon.Cron.Expression

        @renames %{in: :schedule_in, at: :schedule_at}

        def start_link(_opts), do: Agent.start_link(fn -> %{} end, name: __MODULE__)

        @impl true
        def schedule_once(worker, args, opts) do
          insert_opts = for {key, value} <- opts, do: {Map.get(@renames, key, key), value}

          with {:ok, job} <- Kathikon.insert(worker, args, insert_opts) do
            {:ok, job.id}
          end
        end

        @impl true
        def schedule_recurring(worker, args, opts) do
          {cron, opts} = Keyword.pop!(opts, :cron)
          {id, opts} = Keyword.pop(opts, :id, "memory-#{System.unique_integer([:positive])}")

          if Kathikon.Cron.valid?(cron) do
            schedule = %{
              id: id,
              worker: worker,
              args: args,
              cron: cron,
              opts: opts,
              last_fired_at: nil
            }

            Agent.update(__MODULE__, &Map.put(&1, id, schedule))
            {:ok, id}
          else
            {:error, :invalid_cron}
          end
        end

        @impl true
        def update_schedule(id, opts) do
          with {:ok, schedule} <- fetch_schedule(id),
               cron = Keyword.get(opts, :cron, schedule.cron),
               true <- Kathikon.Cron.valid?(cron) or {:error, :invalid_cron} do
            updated = %{schedule | cron: cron, last_fired_at: nil}
            Agent.update(__MODULE__, &Map.put(&1, id, updated))
            {:ok, updated}
          end
        end

        @impl true
        def fetch_schedule(id) do
          case Agent.get(__MODULE__, &Map.fetch(&1, id)) do
            {:ok, schedule} -> {:ok, schedule}
            :error -> {:error, :not_found}
          end
        end

        @impl true
        def cancel_schedule(id), do: Agent.update(__MODULE__, &Map.delete(&1, id))

        @impl true
        def list_schedules(_opts), do: {:ok, Agent.get(__MODULE__, &Map.values/1)}

        def fire_due(now \\ DateTime.utc_now()) do
          due =
            Agent.get_and_update(__MODULE__, fn schedules ->
              due =
                Enum.filter(Map.values(schedules), &Expression.due?(&1.cron, &1.last_fired_at, now))

              fired = Map.new(due, &{&1.id, %{&1 | last_fired_at: now}})
              {due, Map.merge(schedules, fired)}
            end)

          Enum.each(due, &Kathikon.insert(&1.worker, &1.args, &1.opts))
          length(due)
        end
      end

  Add `MyApp.MemoryScheduler` to the application supervision tree so the
  `Agent` runs. `Kathikon.Scheduler.schedule/3` and the `Kathikon.Cron`
  functions then use it:

      {:ok, id} = Kathikon.Cron.insert(MyApp.DigestWorker, %{}, cron: "0 9 * * *")
      1 = MyApp.MemoryScheduler.fire_due(~U[2026-01-05 09:00:10Z])

  `Kathikon.Scheduler.list_schedules/1` and `Kathikon.Cron.list/1` return the
  maps the adapter returns, so an adapter may choose its own keys. The
  built-in adapter documents its keys in `t:Kathikon.Scheduler.BuiltIn.schedule/0`.
  """

  @typedoc """
  Identifier of a recurring schedule.

  The adapter chooses the type. The built-in adapter uses a string such as
  `"3f9a1c0d5b7e2a64"` or the `:id` option. The Quantum adapter uses the Quantum
  job name, such as `:digest` or `"kathikon_MyApp.DigestWorker_12"`.
  """
  @type schedule_id :: term()

  @typedoc """
  Map that describes a recurring schedule.

  The adapter chooses the keys. The built-in adapter returns
  `t:Kathikon.Scheduler.BuiltIn.schedule/0`, for example
  `%{id: "3f9a1c0d5b7e2a64", cron: "0 9 * * *", queue: :default, ...}`.
  """
  @type schedule :: map()

  @doc """
  Creates one job that runs later, or immediately when no time is given.

  ## Arguments

    * `worker` - a module that implements `Kathikon.Worker`.
    * `args` - the job arguments. `Kathikon.Scheduler.schedule/3` only passes a map.
    * `opts` - keyword list. `:at` (`DateTime` or `NaiveDateTime`) and `:in`
      (seconds) set the run time. The other keys are `Kathikon.insert/3` options.

  ## Returns

    * `{:ok, job_id}` with the id of the new job.
    * `{:error, reason}` when the job cannot be created. The built-in adapter
      returns `{:error, {:invalid_schedule_at, reason}}` for an unusable `:at`.

  ## Example

      {:ok, job_id} = MyApp.MemoryScheduler.schedule_once(MyApp.EmailWorker, %{}, in: 60)
  """
  @callback schedule_once(worker :: module(), args :: term(), opts :: keyword()) ::
              {:ok, term()} | {:error, term()}

  @doc """
  Registers a recurring schedule.

  ## Arguments

    * `worker` - a module that implements `Kathikon.Worker`.
    * `args` - the job arguments for every job the schedule creates.
    * `opts` - keyword list. `:cron` is always present and holds the cron
      expression. The other keys (`:queue`, `:id`, `Kathikon.insert/3` options)
      describe the jobs to create.

  ## Returns

    * `{:ok, schedule_id}` with the id of the new schedule.
    * `{:error, :invalid_cron}` when the expression does not parse.
    * `{:error, reason}` for any other failure.

  ## Example

      {:ok, id} =
        MyApp.MemoryScheduler.schedule_recurring(MyApp.DigestWorker, %{},
          cron: "0 9 * * *",
          queue: :default
        )
  """
  @callback schedule_recurring(worker :: module(), args :: term(), opts :: keyword()) ::
              {:ok, schedule_id()} | {:error, term()}

  @doc """
  Changes a registered recurring schedule.

  ## Arguments

    * `schedule_id` - the id that `c:schedule_recurring/3` returned.
    * `opts` - the changes. `:cron` is the common key. An adapter documents the
      other keys it supports.

  ## Returns

    * `{:ok, schedule}` with the updated schedule.
    * `{:error, :not_found}` when no schedule has that id.
    * `{:error, :invalid_cron}` when the new expression does not parse.
    * `{:error, reason}` for any other failure, such as `{:error, :not_supported}`
      from an adapter that cannot update schedules.

  ## Example

      {:ok, schedule} = MyApp.MemoryScheduler.update_schedule(id, cron: "0 10 * * *")
  """
  @callback update_schedule(schedule_id :: schedule_id(), opts :: keyword()) ::
              {:ok, schedule()} | {:error, term()}

  @doc """
  Returns one registered recurring schedule.

  ## Arguments

    * `schedule_id` - the id that `c:schedule_recurring/3` returned.

  ## Returns

    * `{:ok, schedule}` with the schedule map.
    * `{:error, :not_found}` when no schedule has that id.
    * `{:error, reason}` for any other failure.

  ## Example

      {:ok, schedule} = MyApp.MemoryScheduler.fetch_schedule(id)
      schedule.cron
  """
  @callback fetch_schedule(schedule_id :: schedule_id()) ::
              {:ok, schedule()} | {:error, term()}

  @doc """
  Removes a recurring schedule.

  Jobs the schedule already created are not affected.

  ## Arguments

    * `schedule_id` - the id that `c:schedule_recurring/3` returned.

  ## Returns

    * `:ok` when the schedule is gone. Both shipped adapters also return `:ok`
      for an unknown id.
    * `{:error, reason}` when the removal fails.

  ## Example

      :ok = MyApp.MemoryScheduler.cancel_schedule(id)
  """
  @callback cancel_schedule(schedule_id :: schedule_id()) :: :ok | {:error, term()}

  @doc """
  Lists all registered recurring schedules.

  ## Arguments

    * `opts` - keyword list reserved for filters. The shipped adapters ignore it.

  ## Returns

    * `{:ok, schedules}` with a list of schedule maps in no particular order.
    * `{:error, reason}` when the adapter cannot list them.

  ## Example

      {:ok, schedules} = MyApp.MemoryScheduler.list_schedules([])
  """
  @callback list_schedules(opts :: keyword()) :: {:ok, [schedule()]} | {:error, term()}
end
