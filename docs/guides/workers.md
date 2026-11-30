# Workers

Workers are modules that implement `Kathikon.Worker`. The dispatcher calls `perform/1` when a job is claimed.

## Defining a worker

```elixir
defmodule MyApp.Workers.ChargeCustomer do
  use Kathikon.Worker

  @impl true
  def perform(%Kathikon.Job{args: %{"invoice_id" => id}} = job) do
  #  ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  #  `job` includes id, queue, attempts, priority, timestamps and errors

    case MyApp.Billing.charge(id) do
      :ok -> :ok
      {:error, :card_declined} -> {:error, :card_declined}
    end
  end
end
```

`use Kathikon.Worker` sets `@behaviour Kathikon.Worker`. You must implement `perform/1`. The attempt number that is running is `job.attempts + 1`.

## Uniqueness

Coalesce duplicate enqueues with `unique:` on the worker or on `Kathikon.insert/3`. A duplicate returns the existing job instead of inserting a second one.

```elixir
defmodule MyApp.Workers.MediaProcess do
  use Kathikon.Worker,
    unique: [period: 60, criteria: fn job -> job.args["media_id"] end]

  @impl true
  def perform(%Kathikon.Job{args: %{"media_id" => id}}) do
    MyApp.Media.process(id)
    :ok
  end
end

# Same media_id within 60s returns the existing job
{:ok, job} = Kathikon.insert(MyApp.Workers.MediaProcess, %{"media_id" => 42})
{:ok, ^job} = Kathikon.insert(MyApp.Workers.MediaProcess, %{"media_id" => 42})

# Override per insert: merged over the worker's options, so the
# worker's criteria still applies and only the period changes
Kathikon.insert(MyApp.Workers.MediaProcess, args, unique: [period: 5])

# Disable per insert
Kathikon.insert(MyApp.Workers.MediaProcess, args, unique: false)
```

An insert-level `unique:` list is merged over the worker's `unique:` list, key by key. Leaving out `criteria:` at insert level keeps the worker's criteria; to go back to the default `{queue, args}`, pass it explicitly:

```elixir
Kathikon.insert(MyApp.Workers.MediaProcess, args,
  unique: [period: 5, criteria: &Kathikon.Unique.default_criteria/1]
)
```

`unique: nil` uses the worker's options unchanged. `unique: true`, unknown keys, unknown states and a missing `:period` raise `ArgumentError` from `insert/3`. In `insert_many/2` they become `{index, {:invalid_unique, message}}` errors instead.

| Option | Meaning |
|--------|---------|
| `:period` | Seconds, or `:infinity`. A conflict is a matching job inside this window, measured from `:timestamp` |
| `:criteria` | A function of the built `%Kathikon.Job{}`, or a `{module, function}` pair. Its return value is hashed together with the worker module. Defaults to `{queue, args}` |
| `:timestamp` | `:inserted_at` (default) or `:scheduled_at`. The anchor for `:period` |
| `:states` | `:successful` (default) or an explicit list of states that count as a conflict |
| `:on_conflict` | `:coalesce` (default) returns `{:ok, existing}`; `:error` returns `{:error, :unique}` |

The default `:successful` blocks while a job is in flight (`:scheduled`, `:available`, `:claimed`, `:running`, `:retryable`, `:waiting_for_children`) or has `:completed`. It does not block when a job has `:failed`, `:dead`, `:cancelled` or `:discarded`, so a retry can replace a job that gave up. `insert_many/2` applies the same rules per spec.

`period: :infinity` with `:completed` in `states:` (the default) blocks until the completed job is pruned, which happens after `retention_period`.

Because a coalesced insert returns a job that already exists, check `job.state` when it matters. A `:completed` job means no new work will run, and Kathikon logs a warning. `insert/3`, `schedule/3` and cron runs emit `[:kathikon, :job, :coalesced]` for each coalesce. `insert_many/2` counts coalesced specs in its result and in the `[:kathikon, :job, :inserted_many]` measurements, and emits one `:coalesced` event per spec only with `telemetry: :per_job`.

### Return values and errors

| Call | Result |
|------|--------|
| No conflict | `{:ok, job}` with a new id |
| Conflict, `on_conflict: :coalesce` | `{:ok, existing}` |
| Conflict, `on_conflict: :error` | `{:error, :unique}` |
| `criteria:` raised, threw or exited | `{:error, {:unique_key_failed, reason}}` |
| Storage backend has no `insert_unique/2` | `{:error, :unique_not_supported}` |
| Invalid `unique:` options | `ArgumentError` from `insert/3`; `{index, {:invalid_unique, message}}` in `insert_many/2` |

`rerun/2` and `retry_dead/2` insert with `unique: false` unless you pass `unique:`. If an explicit `unique:` coalesces into the original job, they return `{:error, :coalesced}`.

### How long index rows live

Mnesia stores one `:kathikon_unique` row per unique job. The row stays until the job is deleted. The pruner deletes completed, cancelled and discarded jobs after `retention_period`. Failed and dead jobs are never pruned, so their rows are removed once the job is older than `retention_period`: by the pruner on each tick, and by any insert that reads them. If `states:` includes `:failed` or `:dead` and `period` is longer than `retention_period`, those jobs stop blocking after `retention_period`.

The Ecto backend has no index table. The fingerprint is a column of the job row, so deleting a job frees it. For failed and dead jobs the pruner and any matching insert set the column to `NULL` after `retention_period`, and the job stays. The effect on `states:` and `period` is the same.

A cleared fingerprint is not restored. That matters only if the job could run again, and a failed or dead job cannot: `retry/2` refuses it with `{:error, {:invalid_transition, state, target}}`. To run it again, use `retry_dead/2` or `rerun/2`, which insert a new job. That job is unique only if you pass `unique:`, so a later matching insert creates a second job unless you do.

### Choosing the criteria

`criteria:` decides what counts as "the same job". Return only the part you care about:

```elixir
defmodule MyApp.Workers.MediaProcess do
  use Kathikon.Worker,
    unique: [period: 60, criteria: &__MODULE__.unique_key/1]

  def unique_key(job), do: job.args["media_id"]

  @impl true
  def perform(%Kathikon.Job{args: %{"media_id" => id}}), do: MyApp.Media.process(id)
end

# Same media_id, different other args: still one job
Kathikon.insert(MyApp.Workers.MediaProcess, %{"media_id" => 42, "requested_at" => 1})
Kathikon.insert(MyApp.Workers.MediaProcess, %{"media_id" => 42, "requested_at" => 2})

# At insert time, an anonymous function is fine
Kathikon.insert(MyApp.Workers.MediaProcess, args,
  unique: [period: 5, criteria: fn job -> {job.queue, job.args["media_id"]} end]
)
```

Rules for the function:

- **Pure and deterministic.** Same job in, same term out. Do not read the clock, a database or a random source. Maps are encoded deterministically, so key order does not matter.
- **It runs once, before storage**, in the process that called `insert/3`, never inside a Mnesia transaction. If it raises, throws or exits, the insert returns `{:error, {:unique_key_failed, reason}}`. In `insert_many/2` the failing spec is reported in `errors` at its input index (or aborts the call with `on_error: :abort`), and the other specs still insert.
- **The worker module is always part of the hash**, so two workers returning the same term never collide.
- **In `use Kathikon.Worker`**, an anonymous function, an external capture (`&Mod.fun/1`) or `{module, function}` all work.
- **Changing the function changes the fingerprints.** After a deploy that changes it, old jobs stop matching new inserts. Old jobs still block inserts that use the old fingerprint until their period ends; new inserts use the new fingerprint and do not see them.
- **An OTP upgrade can change the fingerprints too.** The term is encoded with `:erlang.term_to_binary/2` and `[:deterministic]`, which is stable within one OTP release. The encoding is identical on OTP 27, 28 and 29, but a later release may change it, with the same effect as changing the function.

### Migrating from Oban

Kathikon has no `:keys` or `:fields`. Express both as a `criteria:` function:

| Oban (`Oban.Worker`) | Kathikon |
|---|---|
| `unique: [period: 60]` (default fields: worker, queue, args) | `unique: [period: 60]` (default criteria `{queue, args}`; the worker is always hashed) |
| `unique: [period: 60, keys: [:url]]` (the `url` arg, plus worker and queue) | `unique: [period: 60, criteria: fn job -> {job.queue, job.args["url"]} end]` |
| `unique: [period: 60, fields: [:args]]` | `unique: [period: 60, criteria: fn job -> job.args end]`. Kathikon always includes the worker, so two workers never coalesce here even if Oban's `fields` would allow it |
| `unique: [states: :successful]` (default) | Default `:states`, the same intent |
| `unique: [timestamp: :scheduled_at]` | `unique: [timestamp: :scheduled_at]` |

Oban's `:fields` chooses job columns and `:keys` chooses keys inside `args`. Kathikon has one `criteria:` function for both, so the same word no longer means two things. Check each worker against the table before you port it.

## Return values

| Return | Effect |
|--------|--------|
| `:ok` | The job completes. The stored result is `:ok`. |
| `{:ok, value}` | The job completes. The stored result is `value`, unless the job was inserted with `result: :discard`. Read it with `Kathikon.result/1`. |
| `{:error, reason}` | The attempt fails. The job becomes `:retryable` with backoff, or `:dead` when `max_attempts` is used up. |
| `{:retry, reason}` | Same as `{:error, reason}`. |
| `{:discard, reason}` | The job becomes `:discarded` and never runs again. No error entry is added and `attempts` does not change. |
| `{:sleep, seconds}` | The job returns to `:scheduled` and runs again after `seconds`. It is not a failure: `attempts` and `errors` do not change. |
| Anything else | The job fails with `{:invalid_return, value}`, and the dispatcher keeps running. |

```elixir
# Success
:ok

# Success with a result
{:ok, %{"rows" => 3}}

# Defer without failure. The promoter makes the job :available when it is due.
{:sleep, 60}

# Transient failure: the job retries, and the attempt and reason are recorded.
{:error, :timeout}
{:error, %{status: 503}}

# Permanent failure: no retry.
{:discard, :invalid_address}
```

`{:sleep, seconds}` requires a positive integer. Any other value counts as the failure `{:error, {:invalid_sleep, value}}`.

Do not return any other value. The dispatcher has no handler for it, so the dispatcher process crashes and the job stays `:running`.

A return value outside this table is a bug in the worker. The job fails with `{:invalid_return, value}` and retries like any other error, so the bug shows up in `Kathikon.errors/1` and in `[:kathikon, :job, :retry]` telemetry.

## Exceptions and throws

A raise, a throw or an exit inside `perform/1` counts as a failed attempt:

```elixir
def perform(_job), do: raise("boom")      # reason: {:exception, %RuntimeError{}, stacktrace}
def perform(_job), do: throw(:stop)       # reason: {:throw, :stop}
def perform(_job), do: exit(:shutdown)    # reason: {:exit, :shutdown}
```

Return `{:error, reason}` for failures you expect. Keep exceptions for programmer errors.

## Enqueueing work for a worker

```elixir
{:ok, job} =
  Kathikon.insert(MyApp.Workers.ChargeCustomer, %{"invoice_id" => "INV-99"},
    queue: :billing,
    max_attempts: 5,
    priority: 3
  )
```

Args must be a map. Both backends store it as an Erlang term, so it comes back exactly as inserted. String keys and simple values keep jobs easy to inspect and to move between backends.

## Idempotency

Kathikon runs a job at least once. A worker can run more than once for the same job, for example after a failed attempt or a crash that left a job half done. Make `perform/1` safe to repeat:

```elixir
def perform(%{args: %{"order_id" => id}}) do
  # Good: billing API keyed by order_id is idempotent
  MyApp.Billing.capture_once(id)
  :ok
end
```

## IO-bound vs CPU-bound work

- **IO-bound** (HTTP, email, DB): higher concurrency per queue is fine.
- **CPU-bound** (PDF, image processing): use a dedicated queue with low concurrency.

See [Queues & concurrency](queues-and-concurrency.md).

## Related

- `Kathikon.Worker`, the behaviour definition
- [Retries & errors](retries-and-errors.md)
- `Kathikon.Worker`
