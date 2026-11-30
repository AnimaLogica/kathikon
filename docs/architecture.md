# Architecture

Kathikon runs one supervision tree. `Kathikon.Application` starts it at boot, or you start it yourself with `Kathikon` in your own supervision tree (see `Kathikon.child_spec/1`).

```
Kathikon.Supervisor
├── Registry                       (finds dispatchers by queue name)
├── Kathikon.QueueControl          (which queues are paused on this node)
├── Kathikon.Queue.Supervisor      (rest_for_one)
│   ├── Kathikon.Queue             (DynamicSupervisor, one Dispatcher per queue)
│   └── Kathikon.Queue.Starter     (starts the configured dispatchers, again after each restart)
├── Kathikon.Scheduler.Promoter    (makes due :scheduled jobs :available)
├── Kathikon.Pruner                (deletes terminal jobs after retention_period)
└── Kathikon.Scheduler.BuiltIn.Tick   (fires cron schedules, unless cron_tick: false)
```

Before the tree starts, `Kathikon.Storage.setup/0` prepares the storage backend. If the database cannot be reached, the tree starts anyway and the setup is retried in the background. A starter process next to it starts a dispatcher for every configured queue, and starts them again whenever `Kathikon.Queue` restarts. The dispatchers, the promoter, the pruner and the cron tick survive storage errors and back off until storage answers (see `docs/guides/deploying.md`).

Scheduling adapters (`Kathikon.Scheduler.BuiltIn` and the optional `Kathikon.Scheduler.Quantum`) insert durable jobs. They never run workers.

Storage is the `Kathikon.Storage` behaviour. The default backend is `Kathikon.Storage.Mnesia`. `Kathikon.Storage.Ecto` stores jobs in PostgreSQL, MySQL or SQLite. See [Storage](storage.md).

`docs/v0_2_0_architecture_review.md` is the analysis behind the move from v0.1.0 to v0.2.0. It is kept for history and is not part of the published guides.
