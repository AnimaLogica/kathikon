defmodule Kathikon.Config do
  @moduledoc """
  Reads the `config :kathikon, ...` settings.

  Each function reads one key from the application environment on every call,
  so a change to the environment takes effect the next time the value is read.
  Some processes read a value once, when they start: a dispatcher reads
  `:poll_interval` and its queue's `:concurrency` at start, and the pruner and the
  scheduler processes read their intervals at start.

  ## Settings

  | Key | Function | Default | Type |
  |-----|----------|---------|------|
  | `:queues` | `queues/0` | `[default: [concurrency: 10]]` | `[{atom(), keyword()}]` |
  | `:poll_interval` | `poll_interval/0` | `200` | milliseconds |
  | `:scheduler_interval` | `scheduler_interval/0` | `1_000` | milliseconds |
  | `:prune_interval` | `prune_interval/0` | `60_000` | milliseconds |
  | `:retention_period` | `retention_period/0` | 7 days in milliseconds | milliseconds |
  | `:prune_batch_size` | `prune_batch_size/0` | `500` | positive integer |
  | `:max_attempts` | `max_attempts/0` | `20` | positive integer |
  | `:insert_many_chunk_size` | `insert_many_chunk_size/0` | `500` | positive integer |
  | `:timezone` | `timezone/0` | `"Etc/UTC"` | IANA zone name, a string |
  | `:scheduler` | `scheduler_module/0` | `Kathikon.Scheduler.BuiltIn` | module |
  | `:result` | `result_storage/0` | `:store` | `:store` or `:discard`. Not used, see `result_storage/0`. |
  | `:repo` | `repo/0`, `repo!/0` | `nil` | Ecto repo module |
  | `:autostart` | `autostart?/0` | `true` | boolean |
  | `:dispatch` | `dispatch?/0` | `true` | boolean |
  | `:undecodable` | `undecodable/0` | `:skip` | `:skip` or `:cancel` |
  | `:mnesia_copies` | `mnesia_copies/0` | `:auto` | `:auto`, `:ram` or `:disc` |

  Other keys are read where they are used: `:storage_backend` (the
  `Kathikon.Storage` module, `Kathikon.Storage.Mnesia` by default), `:cron_tick`
  (set `false` to not start the cron tick) and `:quantum_scheduler` (the Quantum
  module when `scheduler: Kathikon.Scheduler.Quantum`).

  ## Example

      config :kathikon,
        queues: [default: [concurrency: 10], emails: [concurrency: 5]],
        poll_interval: 200,
        scheduler_interval: 1_000,
        prune_interval: 60_000,
        retention_period: :timer.hours(24 * 7),
        max_attempts: 20,
        insert_many_chunk_size: 500,
        timezone: "Etc/UTC",
        mnesia_copies: :auto

  Read the values at runtime:

      iex> :ok = Application.put_env(:kathikon, :queues, default: [concurrency: 10], emails: [concurrency: 5])
      iex> Kathikon.Config.concurrency(:emails)
      5
      iex> Kathikon.Config.queue_names()
      [:default, :emails]

  See `docs/guides/configuration.md`.
  """

  @default_queues [default: [concurrency: 10]]
  @default_poll_interval 200
  @default_scheduler_interval 1_000
  @default_prune_interval 60_000
  @default_retention_period :timer.hours(24 * 7)
  @default_prune_batch_size 500
  @default_max_attempts 20
  @default_timezone "Etc/UTC"
  @default_insert_many_chunk_size 500

  @doc """
  Returns the queue definitions: a keyword list of queue name to queue options.

  The only queue option is `:concurrency`, the number of jobs the queue runs at a
  time. Config key: `:queues`. Default: `[default: [concurrency: 10]]`.

  ## Examples

      iex> :ok = Application.delete_env(:kathikon, :queues)
      iex> Kathikon.Config.queues()
      [default: [concurrency: 10]]
      iex> :ok = Application.put_env(:kathikon, :queues, emails: [concurrency: 5])
      iex> Kathikon.Config.queues()
      [emails: [concurrency: 5]]
  """
  @spec queues() :: [{atom(), keyword()}]
  def queues, do: get(:queues, @default_queues)

  @doc """
  Returns the names of the configured queues, in config order.

  The application starts a dispatcher for each of them at boot. Config key:
  `:queues`.

  ## Examples

      iex> :ok = Application.put_env(:kathikon, :queues, default: [concurrency: 10], emails: [concurrency: 5])
      iex> Kathikon.Config.queue_names()
      [:default, :emails]
  """
  @spec queue_names() :: [atom()]
  def queue_names do
    queues() |> Keyword.keys()
  end

  @doc """
  Returns the options of one queue.

  A queue that is not configured gets `[concurrency: 10]`. Config key: `:queues`.

  ## Arguments

    * `queue` - the queue name, an atom.

  ## Examples

      iex> :ok = Application.put_env(:kathikon, :queues, emails: [concurrency: 5])
      iex> Kathikon.Config.queue_config(:emails)
      [concurrency: 5]
      iex> Kathikon.Config.queue_config(:other)
      [concurrency: 10]
  """
  @spec queue_config(atom()) :: keyword()
  def queue_config(queue) do
    Keyword.get(queues(), queue, concurrency: 10)
  end

  @doc """
  Returns how many jobs a queue runs at the same time.

  This is the `:concurrency` of the queue's options, or `10` when the queue is not
  configured or has no `:concurrency`. Config key: `:queues`.

  ## Arguments

    * `queue` - the queue name, an atom.

  ## Examples

      iex> :ok = Application.put_env(:kathikon, :queues, emails: [concurrency: 5], bare: [])
      iex> {Kathikon.Config.concurrency(:emails), Kathikon.Config.concurrency(:bare), Kathikon.Config.concurrency(:other)}
      {5, 10, 10}
  """
  @spec concurrency(atom()) :: pos_integer()
  def concurrency(queue) do
    queue_config(queue) |> Keyword.get(:concurrency, 10)
  end

  @doc """
  Returns how often a dispatcher polls storage for available jobs, in
  milliseconds.

  Config key: `:poll_interval`. Default: `200`. A dispatcher reads it when it
  starts. It applies to every queue.

  Each poll of a queue with free slots is one storage transaction, even when
  the queue is empty. That is cheap on Mnesia. On the Ecto backend use `1_000`
  or more; "Set the poll interval and size the connection pool" in
  `docs/guides/deploying.md` has the arithmetic.

  ## Examples

      iex> :ok = Application.delete_env(:kathikon, :poll_interval)
      iex> Kathikon.Config.poll_interval()
      200
      iex> :ok = Application.put_env(:kathikon, :poll_interval, 500)
      iex> Kathikon.Config.poll_interval()
      500
  """
  @spec poll_interval() :: pos_integer()
  def poll_interval, do: get(:poll_interval, @default_poll_interval)

  @doc """
  Returns how often the scheduler runs, in milliseconds.

  The scheduler promoter moves due `:scheduled` jobs to `:available` and the cron
  tick fires due cron schedules at this interval. Config key:
  `:scheduler_interval`. Default: `1_000`.

  ## Examples

      iex> :ok = Application.delete_env(:kathikon, :scheduler_interval)
      iex> Kathikon.Config.scheduler_interval()
      1000
  """
  @spec scheduler_interval() :: pos_integer()
  def scheduler_interval, do: get(:scheduler_interval, @default_scheduler_interval)

  @doc """
  Returns how often the pruner looks for old terminal jobs, in milliseconds.

  Config key: `:prune_interval`. Default: `60_000`.

  ## Examples

      iex> :ok = Application.delete_env(:kathikon, :prune_interval)
      iex> Kathikon.Config.prune_interval()
      60000
  """
  @spec prune_interval() :: pos_integer()
  def prune_interval, do: get(:prune_interval, @default_prune_interval)

  @doc """
  Returns how long the pruner keeps a `:completed`, `:cancelled` or `:discarded`
  job after it ended, in milliseconds.

  Config key: `:retention_period`. Default: 7 days (`604_800_000`).

  ## Examples

      iex> :ok = Application.delete_env(:kathikon, :retention_period)
      iex> Kathikon.Config.retention_period()
      604800000
      iex> :ok = Application.put_env(:kathikon, :retention_period, :timer.hours(1))
      iex> Kathikon.Config.retention_period()
      3600000
  """
  @spec retention_period() :: pos_integer()
  def retention_period, do: get(:retention_period, @default_retention_period)

  @doc """
  Returns how many jobs the pruner deletes in one transaction.

  Config key: `:prune_batch_size`. Default: `500`. The pruner deletes batches until
  one comes back smaller than this, or until it has spent 5 seconds in the tick, so a
  large backlog is worked off over several ticks instead of in one long transaction.

  ## Examples

      iex> :ok = Application.delete_env(:kathikon, :prune_batch_size)
      iex> Kathikon.Config.prune_batch_size()
      500
  """
  @spec prune_batch_size() :: pos_integer()
  def prune_batch_size, do: get(:prune_batch_size, @default_prune_batch_size)

  @doc """
  Returns the default `:max_attempts` of a new job.

  `Kathikon.insert/3` uses it when the insert has no `:max_attempts` option.
  Config key: `:max_attempts`. Default: `20`.

  ## Examples

      iex> :ok = Application.delete_env(:kathikon, :max_attempts)
      iex> Kathikon.Config.max_attempts()
      20
      iex> :ok = Application.put_env(:kathikon, :max_attempts, 5)
      iex> Kathikon.Config.max_attempts()
      5
  """
  @spec max_attempts() :: pos_integer()
  def max_attempts, do: get(:max_attempts, @default_max_attempts)

  @doc """
  Returns the default number of jobs `Kathikon.insert_many/2` writes in one
  storage transaction.

  Config key: `:insert_many_chunk_size`. Default: `500`.

  ## Raises

  `ArgumentError` when the configured value is not a positive integer.

  ## Examples

      iex> :ok = Application.delete_env(:kathikon, :insert_many_chunk_size)
      iex> Kathikon.Config.insert_many_chunk_size()
      500
      iex> :ok = Application.put_env(:kathikon, :insert_many_chunk_size, 0)
      iex> Kathikon.Config.insert_many_chunk_size()
      ** (ArgumentError) invalid :insert_many_chunk_size 0
  """
  @spec insert_many_chunk_size() :: pos_integer()
  def insert_many_chunk_size do
    case get(:insert_many_chunk_size, @default_insert_many_chunk_size) do
      size when is_integer(size) and size > 0 -> size
      other -> raise ArgumentError, "invalid :insert_many_chunk_size #{inspect(other)}"
    end
  end

  @doc """
  Returns the IANA timezone name used for cron expressions and for naive
  `:schedule_at` values.

  Config key: `:timezone`. Default: `"Etc/UTC"`. Other zones need
  `config :elixir, :time_zone_database, Tzdata.TimeZoneDatabase`.

  ## Examples

      iex> :ok = Application.delete_env(:kathikon, :timezone)
      iex> Kathikon.Config.timezone()
      "Etc/UTC"
      iex> :ok = Application.put_env(:kathikon, :timezone, "Europe/Athens")
      iex> Kathikon.Config.timezone()
      "Europe/Athens"
  """
  @spec timezone() :: String.t()
  def timezone, do: get(:timezone, @default_timezone)

  @doc """
  Returns the scheduler adapter module.

  Config key: `:scheduler`. Default: `Kathikon.Scheduler.BuiltIn`. The other
  adapter in the package is `Kathikon.Scheduler.Quantum`.

  ## Examples

      iex> :ok = Application.delete_env(:kathikon, :scheduler)
      iex> Kathikon.Config.scheduler_module()
      Kathikon.Scheduler.BuiltIn
  """
  @spec scheduler_module() :: module()
  def scheduler_module, do: get(:scheduler, Kathikon.Scheduler.BuiltIn)

  @doc """
  Returns the `:result` setting.

  Config key: `:result`. Default: `:store`. Kathikon does not read this value
  anywhere: whether a job keeps its result depends on the `:result` option of
  `Kathikon.insert/3`, which defaults to `:store` regardless of this setting.

  ## Examples

      iex> :ok = Application.delete_env(:kathikon, :result)
      iex> Kathikon.Config.result_storage()
      :store
  """
  @spec result_storage() :: :store | :discard
  def result_storage, do: get(:result, :store)

  @doc """
  Returns the Ecto repo that `Kathikon.Storage.Ecto` uses, or `nil` when none is
  set.

  Config key: `:repo`. Default: `nil`.

  ## Examples

      iex> :ok = Application.delete_env(:kathikon, :repo)
      iex> Kathikon.Config.repo()
      nil
      iex> :ok = Application.put_env(:kathikon, :repo, MyApp.Repo)
      iex> Kathikon.Config.repo()
      MyApp.Repo
  """
  @spec repo() :: module() | nil
  def repo, do: get(:repo, nil)

  @doc """
  Returns the Ecto repo, or raises when none is set.

  Config key: `:repo`.

  ## Raises

  `ArgumentError` when `config :kathikon, repo: MyApp.Repo` is missing.

  ## Examples

      iex> :ok = Application.put_env(:kathikon, :repo, MyApp.Repo)
      iex> Kathikon.Config.repo!()
      MyApp.Repo
      iex> :ok = Application.delete_env(:kathikon, :repo)
      iex> Kathikon.Config.repo!()
      ** (ArgumentError) Kathikon.Storage.Ecto needs a repo: config :kathikon, repo: MyApp.Repo
  """
  @spec repo!() :: module()
  def repo! do
    case repo() do
      nil ->
        raise ArgumentError,
              "Kathikon.Storage.Ecto needs a repo: config :kathikon, repo: MyApp.Repo"

      repo ->
        repo
    end
  end

  @doc """
  Returns whether the `:kathikon` application starts the Kathikon supervision tree
  by itself.

  Config key: `:autostart`. Default: `true`. Only the value `false` turns it off.
  With `config :kathikon, autostart: false` the application starts nothing, and you
  add `Kathikon` to your own supervision tree (see `Kathikon.child_spec/1`) after
  the processes the storage backend needs, such as an Ecto repo.

  ## Examples

      iex> :ok = Application.delete_env(:kathikon, :autostart)
      iex> Kathikon.Config.autostart?()
      true
      iex> :ok = Application.put_env(:kathikon, :autostart, false)
      iex> Kathikon.Config.autostart?()
      false
  """
  @spec autostart?() :: boolean()
  def autostart?, do: get(:autostart, true) != false

  @doc """
  Returns whether this node runs queue dispatchers.

  Config key: `:dispatch`. Default: `true`. Only the value `false` turns it off.
  With `config :kathikon, dispatch: false`, `Kathikon.insert/3` writes the job and
  starts no dispatcher, and so does `Kathikon.start_queue/1`. Some other node must
  run the job. Use it for a script or task that only enqueues jobs, with a backend
  that nodes share, such as `Kathikon.Storage.Ecto`. Mnesia tables belong to one
  node, so no other node would see the job.

  ## Examples

      iex> :ok = Application.delete_env(:kathikon, :dispatch)
      iex> Kathikon.Config.dispatch?()
      true
      iex> :ok = Application.put_env(:kathikon, :dispatch, false)
      iex> Kathikon.Config.dispatch?()
      false
  """
  @spec dispatch?() :: boolean()
  def dispatch?, do: get(:dispatch, true) != false

  @doc """
  Returns what `Kathikon.Storage.Ecto` does when a claim finds a job whose payload
  this node cannot decode: `:skip` or `:cancel`.

  Config key: `:undecodable`. Default: `:skip`, which leaves the job available for a
  node that can decode it, for example one running another release during a rolling
  deploy. `:cancel` cancels it at once, with the reason `:undecodable` in its
  history. Choose `:cancel` only when every node that polls a queue always runs the
  same code. Any value other than `:cancel` means `:skip`. See "Jobs this node cannot
  read" in `Kathikon.Storage.Ecto`.

  ## Examples

      iex> :ok = Application.delete_env(:kathikon, :undecodable)
      iex> Kathikon.Config.undecodable()
      :skip
      iex> :ok = Application.put_env(:kathikon, :undecodable, :cancel)
      iex> Kathikon.Config.undecodable()
      :cancel
      iex> :ok = Application.delete_env(:kathikon, :undecodable)
  """
  @spec undecodable() :: :skip | :cancel
  def undecodable, do: if(get(:undecodable, :skip) == :cancel, do: :cancel, else: :skip)

  @doc """
  Returns the Mnesia table copy type: `:ram` or `:disc`.

  Config key: `:mnesia_copies`. Default: `:auto`, which resolves to `:ram` on
  `nonode@nohost` and on Livebook nodes, and to `:disc` on other named nodes.
  Only `Kathikon.Storage.Mnesia` uses it.

  ## Raises

  `ArgumentError` when the configured value is not `:auto`, `:ram` or `:disc`.

  ## Examples

      iex> :ok = Application.put_env(:kathikon, :mnesia_copies, :disc)
      iex> Kathikon.Config.mnesia_copies()
      :disc
      iex> :ok = Application.put_env(:kathikon, :mnesia_copies, :auto)
      iex> Kathikon.Config.mnesia_copies() in [:ram, :disc]
      true
      iex> :ok = Application.put_env(:kathikon, :mnesia_copies, :bogus)
      iex> Kathikon.Config.mnesia_copies()
      ** (ArgumentError) invalid :mnesia_copies :bogus, expected :auto, :ram, or :disc
  """
  @spec mnesia_copies() :: :ram | :disc
  def mnesia_copies do
    case get(:mnesia_copies, :auto) do
      :auto -> auto_mnesia_copies()
      mode when mode in [:ram, :disc] -> mode
      other -> raise ArgumentError, invalid_mnesia_copies_message(other)
    end
  end

  defp invalid_mnesia_copies_message(mode) do
    "invalid :mnesia_copies #{inspect(mode)}, expected :auto, :ram, or :disc"
  end

  defp auto_mnesia_copies do
    if node() == :nonode@nohost or livebook_node?(), do: :ram, else: :disc
  end

  defp livebook_node? do
    node() |> Atom.to_string() |> String.contains?("livebook")
  end

  defp get(key, default) do
    Application.get_env(:kathikon, key, default)
  end
end
