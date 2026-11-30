# Quick start

Get a working job queue in your Elixir application in a few minutes.

## 1. Add the dependency

```elixir
# mix.exs
def deps do
  [
    {:kathikon, "~> 0.6.0"}
  ]
end
```

Kathikon starts with your application. It sets up the Mnesia tables, then starts the scheduler, the pruner and a dispatcher for each configured queue. To store jobs in PostgreSQL, MySQL or SQLite instead, see the [Ecto backend guide](ecto-backend.md).

## 2. Configure queues

```elixir
# config/config.exs
config :kathikon,
  queues: [
    default: [concurrency: 10],
    emails: [concurrency: 5]
  ]
```

See [Configuration](configuration.md) for all options.

## 3. Define a worker

A worker implements `perform/1`. It returns `:ok` on success or `{:error, reason}` to retry. See [Workers](workers.md) for every return value:

```elixir
defmodule MyApp.Workers.SendEmail do
  use Kathikon.Worker

  @impl true
  def perform(%Kathikon.Job{args: %{"to" => to, "subject" => subject}}) do
    MyApp.Mailer.deliver(to, subject)
    :ok
  end
end
```

## 4. Enqueue a job

```elixir
{:ok, job} =
  Kathikon.insert(MyApp.Workers.SendEmail, %{
    "to" => "user@example.com",
    "subject" => "Welcome"
  })

# job.id    - the id to track the job by
# job.state - :available, ready to run at once
# job.queue - :default
```

The queue's dispatcher claims the job and runs `perform/1` in a separate process. On success the job becomes `:completed`.

## 5. Check job status

```elixir
{:ok, job} = Kathikon.fetch(job.id)
job.state   # :completed, :running, :retryable, :dead, ...
```

## 6. Enable logging (development)

```elixir
# config/dev.exs
Kathikon.Telemetry.attach_default_logger()
```

To attach your own handler, see [Telemetry and observability](telemetry-and-observability.md).

## 7. Try the Livebook demo

Open the [interactive demo](../../livebooks/kathikon_demo.livemd) for examples of scheduling, priority, retries, cancellation, bulk enqueue and pruning.

## Next steps

- [Workers](workers.md): return values, exceptions and idempotency
- [Queues and concurrency](queues-and-concurrency.md): route work to dedicated queues
- [Scheduling](scheduling.md): delay a job with `schedule_in` or `schedule_at`
- [Retries and errors](retries-and-errors.md)
- [Ecto backend](ecto-backend.md): store jobs in PostgreSQL, MySQL or SQLite
