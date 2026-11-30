# Storage

Kathikon v0.2.0 introduces a formal `Kathikon.Storage` behaviour. Mnesia remains the default backend (`Kathikon.Storage.Mnesia`), but the public API does not assume Mnesia.

## Why a behaviour?

Another backend implements the same atomic callbacks and needs no change in the dispatchers or the management API. Two ship: Mnesia (the default) and Ecto for PostgreSQL, MySQL and SQLite (see the [Ecto backend guide](guides/ecto-backend.md)). `insert_jobs/2` is the bulk-write callback. A backend that omits it gets one `insert/1` per plain job and one `insert_unique/2` per unique job. Without `insert_unique/2`, a unique job returns `{:error, :unique_not_supported}`.

Batches and schedules go through the same behaviour (`write_batch/1`, `open_batch/2`, `close_batch/1`, `write_schedule/1`, and so on), so a backend that implements them also runs `Kathikon.Batch` and the built-in cron scheduler. A backend that omits them cannot.

## Atomic operations

All lifecycle transitions (`claim_job`, `complete_job`, `fail_job`, `retry_job`, `discard_job`, `cancel_job`, `move_to_dead_letter`) run inside one storage transaction: a Mnesia transaction, or a SQL transaction with a row lock (`FOR UPDATE`; SQLite takes the write lock for the whole transaction instead). Claims on PostgreSQL and MySQL use `FOR UPDATE SKIP LOCKED`. Avoid read-then-update patterns across separate calls.

## Result storage

Choose per job with the `:result` option of `Kathikon.insert/3`. The `:result` key under `config :kathikon` is not read:

```elixir
Kathikon.insert(MyWorker, args, result: :store)   # default
Kathikon.insert(MyWorker, args, result: :discard)
```

Errors are always stored, as strings, on the job record (`job.errors`) and in history events.

## Term storage tradeoff

Mnesia keeps each job as an Erlang term. The Ecto backend stores the same term, serialized with `:erlang.term_to_binary/1`, in a `payload` column next to plain columns for queue, state, priority and time. Both have these limits:

- Other languages cannot read the payload, and SQL cannot query the args.
- Large or deeply nested terms cost memory and copying.
- Do not decode a binary from an untrusted source with `binary_to_term`.

Keep args small and pass ids that refer to your own data.

## Tables

| Table | Purpose |
|-------|---------|
| `:kathikon_jobs` | Job payloads |
| `:kathikon_history` | Durable lifecycle events |
| `:kathikon_batches` | Batch coordination |
| `:kathikon_schedules` | Built-in recurring registrations |
| `:kathikon_unique` | Uniqueness fingerprint to job id (a bag) |

The Ecto backend has the same tables except the unique table: `kathikon_jobs`, `kathikon_history`, `kathikon_batches` and `kathikon_schedules`, plus `kathikon_meta` for the schema version. The uniqueness fingerprint is a column on `kathikon_jobs`.
