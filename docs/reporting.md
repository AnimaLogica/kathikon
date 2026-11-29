# Reporting

`Kathikon.Report` summarizes the stored jobs.

```elixir
Kathikon.Report.queue_summary()
Kathikon.Report.job_counts()
Kathikon.Report.failure_summary()
Kathikon.Report.dead_letter_summary()
Kathikon.Report.throughput()
Kathikon.Report.latency()
```

## Performance

Each call reads every job from storage and counts in memory. That suits development and moderate volumes. For a large job table, use the telemetry events instead. See [Telemetry](guides/telemetry-and-observability.md).
