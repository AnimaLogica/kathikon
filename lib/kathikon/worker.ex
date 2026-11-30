defmodule Kathikon.Worker do
  @moduledoc """
  The behaviour that job workers implement.

  A worker is a module with `use Kathikon.Worker` and a `c:perform/1` function.
  When a job is claimed, its queue's dispatcher calls `perform/1` with the
  `Kathikon.Job` struct, in a separate process. The return value decides what
  happens to the job: it completes, retries, sleeps or is discarded.

  Kathikon runs a job at least once. A job can run again after a failure, so write
  `perform/1` so that a repeat does no harm. `job.attempts + 1` is the number of
  the attempt that is running.

  ## The contract

    * `use Kathikon.Worker` declares the behaviour and accepts the `:unique`
      option (see below).
    * `c:perform/1` takes the job and returns one of the values in the next
      section.
    * `perform/1` runs in its own process with no time limit. A crash in it is
      caught and counted as a failed attempt.

  ## Return values

  | Return | Effect on the job |
  |--------|-------------------|
  | `:ok` | Completes. The stored result is `:ok`. |
  | `{:ok, value}` | Completes. The stored result is `value`, unless the job was inserted with `result: :discard`. |
  | `{:error, reason}` | The attempt fails. With attempts left, the job becomes `:retryable` and runs again after `Kathikon.Job.backoff_seconds/1`. On the last attempt it becomes `:dead`. |
  | `{:retry, reason}` | Handled exactly like `{:error, reason}`. |
  | `{:discard, reason}` | The job becomes `:discarded` and never runs again. No error entry is added and `attempts` does not change. |
  | `{:sleep, seconds}` | The job returns to `:scheduled` and runs again after `seconds` (a positive integer). It is not a failure: `attempts` and `errors` do not change. Any other `seconds` value counts as the failure `{:invalid_sleep, value}`. |

  A raise, a throw or an exit inside `perform/1` counts as a failed attempt, as if
  it returned `{:error, reason}` with these reasons: `{:exception, exception,
  stacktrace}`, `{:throw, value}` and `{:exit, reason}`.

  Every failed attempt appends an entry to `job.errors` (see
  `Kathikon.errors/1`). `reason` is stored as a string.

  Any other return value is a bug in the worker. The job fails with
  `{:invalid_return, value}` and retries like `{:error, reason}`, and the dispatcher keeps
  running.

  ## Examples

  A worker that delivers an email. A bad address cannot succeed on a retry, so the
  worker discards the job. Other errors are retried:

      defmodule MyApp.WelcomeEmailWorker do
        use Kathikon.Worker

        @impl true
        def perform(%Kathikon.Job{args: %{"to" => to}}) do
          case MyApp.Mailer.deliver(to) do
            :ok -> :ok
            {:error, :invalid_address} -> {:discard, :invalid_address}
            {:error, reason} -> {:error, reason}
          end
        end
      end

  A worker that returns a result, which `Kathikon.result/1` reads later:

      defmodule MyApp.ReportExportWorker do
        use Kathikon.Worker

        @impl true
        def perform(%Kathikon.Job{args: %{"report_id" => report_id}}) do
          {:ok, %{"rows" => MyApp.Reports.count_rows(report_id)}}
        end
      end

  A worker that backs off without failing, for example under a rate limit:

      defmodule MyApp.RateLimitedWorker do
        use Kathikon.Worker

        @impl true
        def perform(%Kathikon.Job{args: %{"user_id" => user_id}}) do
          if MyApp.RateLimiter.allow?(user_id), do: :ok, else: {:sleep, 30}
        end
      end

  A worker that retries server errors and discards client errors:

      defmodule MyApp.WebhookWorker do
        use Kathikon.Worker

        @impl true
        def perform(%Kathikon.Job{args: %{"url" => url}}) do
          case MyApp.Http.post(url) do
            {:ok, status} when status in 200..299 -> :ok
            {:ok, status} when status in 400..499 -> {:discard, {:http_status, status}}
            {:ok, status} -> {:retry, {:http_status, status}}
            {:error, reason} -> {:error, reason}
          end
        end
      end

  These workers are compiled and run in the test suite. Here a queue runs one job
  per outcome, and each job ends in the state the table above gives
  (`MyApp.QueueRunner.drain/1` is a test helper that resumes the queue, waits for
  its jobs to run and pauses it again):

      iex> ids =
      ...>   for {worker, args} <- [
      ...>         {MyApp.WelcomeEmailWorker, %{"to" => "ada@example.com"}},
      ...>         {MyApp.WelcomeEmailWorker, %{"to" => "bad-address"}},
      ...>         {MyApp.WelcomeEmailWorker, %{"to" => "down@example.com"}},
      ...>         {MyApp.RateLimitedWorker, %{"user_id" => 0}},
      ...>         {MyApp.WebhookWorker, %{"url" => "https://busy.example"}}
      ...>       ] do
      ...>     {:ok, job} = Kathikon.insert(worker, args, max_attempts: 3)
      ...>     job.id
      ...>   end
      iex> :ok = MyApp.QueueRunner.drain(:default)
      iex> for id <- ids do
      ...>   {:ok, job} = Kathikon.fetch(id)
      ...>   job.state
      ...> end
      [:completed, :discarded, :retryable, :scheduled, :retryable]

  A result and a client error:

      iex> {:ok, export} = Kathikon.insert(MyApp.ReportExportWorker, %{"report_id" => 7})
      iex> {:ok, hook} = Kathikon.insert(MyApp.WebhookWorker, %{"url" => "https://gone.example"})
      iex> :ok = MyApp.QueueRunner.drain(:default)
      iex> Kathikon.result(export.id)
      {:ok, %{"rows" => 3}}
      iex> {:ok, hook} = Kathikon.fetch(hook.id)
      iex> {hook.state, hook.last_error}
      {:discarded, "{:http_status, 410}"}

  ## Uniqueness

  Pass `unique:` to `use Kathikon.Worker` to make duplicate inserts coalesce into
  one job. The keys are the ones `Kathikon.insert/3` documents: `:period`,
  `:criteria`, `:timestamp`, `:states` and `:on_conflict`. `:criteria` is a
  function of the built `Kathikon.Job`. Its return value is hashed together with
  the worker module. It may be an anonymous function, an external capture
  (`&Mod.fun/1`) or a `{module, function}` pair. It defaults to `{queue, args}`.

      defmodule MyApp.ThumbnailWorker do
        use Kathikon.Worker,
          unique: [period: 60, criteria: fn %Kathikon.Job{args: args} -> args["media_id"] end]

        @impl true
        def perform(%Kathikon.Job{args: %{"media_id" => _media_id}}), do: :ok
      end

  With this worker, two inserts for the same `media_id` within 60 seconds return
  the same job, whatever the other args are. Another worker can name the function
  with a capture or a pair:

      defmodule MyApp.AvatarWorker do
        use Kathikon.Worker, unique: [period: 300, criteria: &__MODULE__.unique_key/1]

        def unique_key(%Kathikon.Job{args: %{"user_id" => user_id}}), do: user_id

        @impl true
        def perform(%Kathikon.Job{args: %{"user_id" => _user_id}}), do: :ok
      end

      defmodule MyApp.AvatarSyncWorker do
        use Kathikon.Worker, unique: [period: 300, criteria: {MyApp.AvatarWorker, :unique_key}]

        @impl true
        def perform(%Kathikon.Job{args: %{"user_id" => _user_id}}), do: :ok
      end

  The `unique:` option of an insert is merged over the worker's setting, key by key, so
  `Kathikon.insert(W, args, unique: [period: 5])` keeps the worker's criteria. `unique: false`
  on an insert switches the worker's setting off. `Kathikon.insert_many/2` applies the same rules to
  each spec.

      iex> {:ok, first} = Kathikon.insert(MyApp.AvatarWorker, %{"user_id" => 1, "size" => 64})
      iex> {:ok, second} = Kathikon.insert(MyApp.AvatarWorker, %{"user_id" => 1, "size" => 128})
      iex> {:ok, third} = Kathikon.insert(MyApp.AvatarSyncWorker, %{"user_id" => 1})
      iex> {second.id == first.id, third.id == first.id}
      {true, false}

  See `docs/guides/workers.md`.
  """

  @doc """
  Runs one attempt of a job.

  The dispatcher calls this function in a separate process after it claims the
  job, with the job in the `:running` state.

  ## Arguments

    * `job` - the `Kathikon.Job` that is running, in the `:running` state.
      `job.args` is the argument map the job was inserted with.
      `job.attempts` is the number of attempts that already ended, so the running
      attempt is `job.attempts + 1`.

  ## Returns

    * `:ok` - success.
    * `{:ok, value}` - success with a result for `Kathikon.result/1`.
    * `{:error, reason}` - failure. The job retries with backoff while attempts
      remain, then moves to `:dead`. `reason` can be any term.
    * `{:retry, reason}` - failure, handled like `{:error, reason}`.
    * `{:discard, reason}` - give up for good. The job becomes `:discarded`.
    * `{:sleep, seconds}` - run the job again after `seconds`, a positive integer.
      Not a failure.

  An exception, throw or exit raised in the function fails the attempt as
  `{:error, reason}` (see the module documentation for the reasons). Any other return
  value fails the attempt with `{:invalid_return, value}`. `{:sleep, value}` with
  anything but a positive integer fails it with `{:invalid_sleep, value}`.

  ## Examples

      defmodule MyApp.FileImportWorker do
        use Kathikon.Worker

        @impl true
        def perform(%Kathikon.Job{args: %{"file" => file}}) do
          case File.read(file) do
            {:ok, data} -> {:ok, %{"bytes" => byte_size(data)}}
            {:error, :enoent} -> {:discard, :file_missing}
            {:error, reason} -> {:error, reason}
          end
        end
      end
  """
  @callback perform(job :: Kathikon.Job.t()) ::
              :ok
              | {:ok, term()}
              | {:error, term()}
              | {:discard, term()}
              | {:retry, term()}
              | {:sleep, pos_integer()}

  @doc """
  Declares the `Kathikon.Worker` behaviour in the calling module.

  ## Options

    * `:unique` - the default uniqueness for inserts of this worker: a keyword list
      (`:period` is required, then `:criteria`, `:timestamp`, `:states`,
      `:on_conflict`) or `false`. It applies to `Kathikon.insert/3`,
      `Kathikon.insert_many/2` and `Kathikon.schedule/3`. An insert that passes its
      own `:unique` list is merged over it, key by key. Omitted, the worker is not unique.

  The option expression is compiled into the worker, so an anonymous function is
  allowed in `:criteria`.

  ## Examples

      iex> MyApp.WelcomeEmailWorker.__info__(:attributes)[:behaviour]
      [Kathikon.Worker]
  """
  defmacro __using__(opts \\ []) do
    unique = Keyword.get(opts, :unique)

    quote do
      @behaviour Kathikon.Worker

      # The option AST is evaluated inside the function body, not stored in a
      # module attribute, so anonymous criteria functions are allowed.
      @doc false
      def unique_opts, do: unquote(unique)

      defoverridable unique_opts: 0
    end
  end
end
