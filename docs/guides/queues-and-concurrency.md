# Queues and concurrency

Each queue has its own dispatcher process. The dispatcher claims jobs from the storage backend and runs them with a bound on how many run at once.

## Configuring queues

```elixir
# config/config.exs
config :kathikon,
  queues: [
    default: [concurrency: 10],
    emails: [concurrency: 5],
    thumbnails: [concurrency: 2]
  ]
```

At startup Kathikon starts one dispatcher for each configured queue. The only queue option is `:concurrency`, the most jobs the queue runs at once on this node. It defaults to `10`.

## Enqueueing to a specific queue

```elixir
{:ok, job} =
  Kathikon.insert(MyApp.Workers.SendEmail, %{"to" => "a@b.com"},
    queue: :emails
  )
```

`Kathikon.insert/3` starts a dispatcher for the queue if none is running, so a queue that is not in the configuration works. It gets the default concurrency of `10`.

## Starting a queue by hand

```elixir
:ok = Kathikon.start_queue(:reports)
```

This does nothing when the queue's dispatcher already runs, and when `dispatch: false` is set.

## How a dispatcher works

Every `poll_interval` milliseconds (default `200`) a dispatcher:

1. Does nothing if the queue is paused.
2. Works out the free slots: `concurrency` minus the jobs it is running.
3. Claims up to that many ready jobs in one atomic step. Each job goes to `:running`, and no two dispatchers get the same job.
4. Starts a separate process for each job, which calls `perform/1`.
5. Writes the outcome to storage when `perform/1` returns.

On Mnesia the default of 200 ms costs little. On the Ecto backend every poll is a database transaction, even on an empty queue, so use `1_000` or more (see [Set the poll interval and size the connection pool](deploying.md#2-set-the-poll-interval-and-size-the-connection-pool)).

```elixir
# Two thumbnail jobs run in parallel and a third waits.
config :kathikon,
  queues: [thumbnails: [concurrency: 2]]
```

Concurrency is per node. Two nodes that share a PostgreSQL or MySQL backend can each run `concurrency` jobs of the same queue.

## Claim order

Among the available jobs of a queue, a dispatcher claims:

1. The highest `priority` first.
2. The oldest `available_at` among equal priorities.

```elixir
Kathikon.insert(MyWorker, %{}, priority: 10)  # claimed before priority: 1
```

See [Scheduling](scheduling.md) for priority with scheduled jobs.

## Pausing a queue

```elixir
:ok = Kathikon.pause_queue(:emails)
Kathikon.queue_status(:emails)   # %{queue: :emails, paused: true}
:ok = Kathikon.resume_queue(:emails)
```

A paused queue claims no new jobs. Running jobs finish, and inserts still work. The pause is held in memory on one node. It is lost when Kathikon restarts and does not reach other nodes.

## Nodes that only enqueue

With `config :kathikon, dispatch: false` a node starts no dispatchers. It can insert jobs but never claims them. Use it for scripts and web nodes that share a PostgreSQL or MySQL backend with worker nodes. See the [Ecto backend guide](ecto-backend.md).

## Isolation between queues

- A dispatcher that crashes is restarted by its supervisor. Other queues are not affected.
- Slow work in `:thumbnails` does not delay `:emails`.
- Each queue has its own concurrency limit.

## Finding a dispatcher

Dispatchers register as `{:dispatcher, queue_name}` in `Kathikon.Registry`:

```elixir
GenServer.whereis({:via, Registry, {Kathikon.Registry, {:dispatcher, :emails}}})
```

## Related

- `Kathikon.Config.concurrency/1` and `Kathikon.Config.queue_names/0`
- `Kathikon.Queue`
- `Kathikon.Dispatcher`
