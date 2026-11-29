# Job lifecycle

States are enforced by `Kathikon.Job.StateMachine`. Invalid transitions return `{:error, {:invalid_transition, from, to}}`.

## States

| State | Meaning |
|-------|---------|
| `:scheduled` | Waiting until `scheduled_at` |
| `:available` | Ready to claim |
| `:claimed` | Claimed by a dispatcher, not running yet |
| `:running` | `perform/1` is executing |
| `:retryable` | Failed with attempts left, waiting for its backoff |
| `:waiting_for_children` | A batch parent waiting for its children |
| `:completed` | Finished successfully |
| `:failed` | Out of attempts. Transient: the job moves to `:dead` in the same step |
| `:dead` | Dead letter: every attempt failed. Stays until `discard_dead/2` moves it to `:discarded` |
| `:cancelled` | Cancelled before it ran |
| `:discarded` | Discarded for good, by the worker or by `discard_dead/2` |

## Worker return values

| Return | Effect |
|--------|--------|
| `:ok`, `{:ok, result}` | The job completes. The result is kept unless the job has `result: :discard` |
| `{:error, reason}` | Retry with backoff, or `:dead` after `max_attempts` |
| `{:retry, reason}` | The same as `{:error, reason}` |
| `{:discard, reason}` | The job becomes `:discarded` |
| `{:sleep, seconds}` | The job returns to `:scheduled`. `attempts` does not change |

See [Workers](guides/workers.md).

## History

Transitions write a history event, which `Kathikon.history/1` returns. The exception is `Kathikon.insert_many/2`, which writes no `:inserted` event unless called with `history: true`.
