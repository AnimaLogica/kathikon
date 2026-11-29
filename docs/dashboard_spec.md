# Dashboard product spec

Reference for building operator UIs on top of `Kathikon.Dashboard`: Phoenix LiveView,
`mix kathikon.ops`, a terminal UI or a remote RPC client.

## Layout

1. **Global commands** (top bar): pause all, resume all, bulk cancel, bulk retry/rerun, purge
2. **Queue summary**: one row per queue with aggregated counts and pause state
3. **Jobs panel**: state tabs, a paginated job table and a per-job detail view

The layout follows Oban Web: the queue summary on top, a filterable job list below,
bulk actions, row actions and job detail on a click of the id.

## State model

From `Kathikon.Job.StateMachine` and `docs/job_lifecycle.md`:

| State | Meaning |
|-------|---------|
| `:scheduled` | Waiting until `scheduled_at` |
| `:available` | Ready to claim |
| `:claimed` | Atomically claimed, not yet running |
| `:running` | `perform/1` is executing |
| `:waiting_for_children` | Batch parent waiting on children |
| `:retryable` | Failed, waiting for backoff retry |
| `:completed` | Success |
| `:failed` | Out of attempts. Transient: moves on to `:dead` or `:discarded` |
| `:dead` | Dead letter: every attempt failed |
| `:cancelled` | Cancelled before completion |
| `:discarded` | Permanently discarded |

Legacy `:executing` normalizes to `:running`.

## Oban mapping

| Oban UI | Kathikon states | Dashboard tab |
|---------|-----------------|---------------|
| Available | `:scheduled`, `:available` | `:available` |
| Executing | `:claimed`, `:running`, `:waiting_for_children` | `:executing` |
| Retryable | `:retryable` | `:retryable` |
| Completed | `:completed` | `:completed` |
| Cancelled | `:cancelled` | `:cancelled` |
| Discarded | `:discarded` only | `:discarded` |
| *(no Oban tab)* | `:failed`, `:dead` | `:dead` |

Kathikon keeps `:dead` apart from `:discarded`. A `:dead` job can be rerun. A `:discarded` job is terminal and can only be purged. Tab mapping is implemented by
`Kathikon.Dashboard.states_for_tab/1`.

## Queue summary columns

UI columns use `ui_counts` on each `queue_summary/1` row. Raw per-state counts remain in
`counts` for drill-down.

| UI column | States summed |
|-----------|---------------|
| Available | `:scheduled` + `:available` |
| Executing | `:claimed` + `:running` + `:waiting_for_children` |
| Completed | `:completed` |
| Retryable | `:retryable` |
| Cancelled | `:cancelled` |
| Failed | `:failed` + `:dead` |
| Discarded | `:discarded` |
| Total | all states |
| Paused | `queue_status/1` → `paused: true/false` |

## Global commands

| Button | API | Notes |
|--------|-----|-------|
| Pause all | `Dashboard.pause_all/0` | Pauses configured and storage-seen queues |
| Resume all | `Dashboard.resume_all/0` | |
| Kill all | `Dashboard.cancel_jobs/1` | Cancels `:scheduled`, `:available` and `:claimed` jobs. Other states appear in `errors` |
| Rerun all | `Dashboard.rerun_jobs/1` | Default states `[:dead, :failed]` |
| Retry | `Dashboard.retry_jobs/1` | Default states `[:retryable, :failed, :dead]` |
| Purge | `Dashboard.purge_jobs/1` or `Dashboard.prune_now/0` | Immediate delete vs retention pruner |
| Promote | `Dashboard.promote_now/0` | Scheduler tick `:scheduled` → `:available` |

`cancel` stops work that has not started. `discard` moves a job to `:discarded`. A job that is
running cannot be killed.

## Per-job actions

`Kathikon.Dashboard.actions_for_state/1` says which buttons to show. It lists what a UI offers, not what the state machine accepts: see "Actions the state machine rejects" below.

| State | cancel | retry | rerun | discard | purge |
|-------|--------|-------|-------|---------|-------|
| `:scheduled` | yes | | | yes | |
| `:available` | yes | | | yes | |
| `:claimed` | yes | | | yes | |
| `:running` | | | | | |
| `:waiting_for_children` | | | | | |
| `:retryable` | yes | yes | | yes | |
| `:failed` | | yes | yes | yes | |
| `:dead` | | yes | yes | yes | |
| `:completed` | | | yes | | yes |
| `:cancelled` | | | | | yes |
| `:discarded` | | | | | yes |

Bulk equivalents: `cancel_jobs/1`, `retry_jobs/1`, `rerun_jobs/1`, `discard_jobs/1`,
`purge_jobs/1`.

## Actions the state machine rejects

The storage state machine does not allow every action that `actions_for_state/1` lists. The call returns an error and the job is unchanged:

| State | Action | Result |
|-------|--------|--------|
| `:retryable` | cancel, discard | `{:error, {:invalid_transition, :retryable, target}}` |
| `:failed`, `:dead` | retry | `{:error, {:invalid_transition, state, :available}}`. Use rerun. |
| `:scheduled`, `:available`, `:claimed` | discard | `{:error, {:invalid_transition, state, :discarded}}` |

Such a job counts under `errors` in the result of a bulk action. A UI should show the error and not assume success.

## Jobs panel

Tabs: `Dashboard.state_tabs/0`

```elixir
Dashboard.list_jobs(queue: :default, tab: :dead, limit: 50, offset: 0)
```

Footer: `Showing at most N jobs out of M`. Always paginate.

Table columns: id, state, queue, worker, attempts (`attempts/max_attempts`), timestamp,
errors, actions (from `actions_for_state/1`).

Job detail: `Dashboard.fetch_job/1` returns a `job` map and a `history` list. Show `parent_job_id`,
`batch_id` and `rerun_of` when they are set.

## Library API

### Read

```elixir
{:ok, queues} = Kathikon.Dashboard.queue_summary()
# each row: %{queue, paused, counts, ui_counts, executing, failed, total}

{:ok, %{jobs: jobs, total: total, limit: 50, offset: 0}} =
  Kathikon.Dashboard.list_jobs(queue: :default, tab: :completed)

{:ok, %{job: job, history: events}} = Kathikon.Dashboard.fetch_job(job_id)

Kathikon.Dashboard.actions_for_state(:dead)
#=> [:retry, :rerun, :discard]
```

`queue_summary/1` builds on `Kathikon.Report.queue_summary/1` and adds dashboard fields
plus queues seen in storage.

### Write

```elixir
Kathikon.Dashboard.pause_all()
Kathikon.Dashboard.resume_all()
Kathikon.Dashboard.pause_queue(:emails)
Kathikon.Dashboard.cancel_job(id)
Kathikon.Dashboard.retry_job(id)
Kathikon.Dashboard.rerun_job(id)
Kathikon.Dashboard.discard_job(id)

Kathikon.Dashboard.cancel_jobs(queue: :default)
Kathikon.Dashboard.retry_jobs(queue: :default)
Kathikon.Dashboard.rerun_jobs(queue: :default, states: [:dead])
Kathikon.Dashboard.discard_jobs(queue: :default)
Kathikon.Dashboard.purge_jobs(queue: :default, states: [:completed])
Kathikon.Dashboard.promote_now()
Kathikon.Dashboard.prune_now()
```

### RPC

```elixir
# Returns the remote Dashboard result directly (not double-wrapped).
{:ok, queues} = Kathikon.Dashboard.RPC.call(:"kathikon@host", :queue_summary, [[]])
:ok = Kathikon.Dashboard.RPC.call(:"kathikon@host", :pause_all, [])
```

Only whitelisted functions are callable. See `Kathikon.Dashboard.RPC.allowed?/1`.

CLI remote (named local node and matching cookie required):

```bash
elixir --name ops@127.0.0.1 --cookie SECRET -S mix kathikon.ops --node kathikon@127.0.0.1 summary
```

## Validation

```bash
mix kathikon.ops summary
mix kathikon.ops jobs --queue default --tab completed --limit 20
mix kathikon.ops show JOB_ID
mix kathikon.ops pause --all
mix kathikon.ops --node kathikon@host summary
```

## LiveDashboard page

An optional Phoenix LiveDashboard tab, `Kathikon.LiveDashboard.Page`. Register it from the host router and set `allow_destructive_actions: true` so pause, kill and retry are enabled. See [LiveDashboard in a Phoenix app](guides/live-dashboard.md).

Demo: `examples/live_dashboard_ops.exs` and [livebooks/live_dashboard.livemd](../livebooks/live_dashboard.livemd).

## Future work

- Full operator LiveView (state tabs and bulk actions) subscribing to `[:kathikon, :job, :*]` (debounced)
- A terminal UI for hosts reachable only over SSH
- Batch status and children links in job detail when `batch_id` is set

## Non-goals

- Killing a running `perform/1`
- Editing job args in the UI
- Multi-cluster aggregated view
- Authn/z (host app responsibility)

## Related docs

- [management_api.md](management_api.md)
- [job_lifecycle.md](job_lifecycle.md)
- [reporting.md](reporting.md)
