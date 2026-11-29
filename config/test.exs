import Config

config :kathikon,
  # Stay on RAM copies even if an RPC test calls Node.start/1. Auto mode
  # switches to disc once the node is no longer nonode@nohost, and that
  # rebuild breaks the running dispatchers.
  mnesia_copies: :ram,
  poll_interval: 50,
  scheduler_interval: 50,
  cron_tick: false,
  prune_interval: 60_000,
  retention_period: 1,
  max_attempts: 3,
  queues: [
    default: [concurrency: 10],
    integration: [concurrency: 10],
    priority: [concurrency: 1]
  ]

# Ecto backend tests need Postgres. Override the defaults with PGUSER,
# PGPASSWORD, PGHOST, PGPORT and KATHIKON_TEST_DB.
config :kathikon, repo: Kathikon.TestRepo

config :kathikon, Kathikon.TestRepo,
  username: System.get_env("PGUSER", "postgres"),
  password: System.get_env("PGPASSWORD", "postgres"),
  hostname: System.get_env("PGHOST", "localhost"),
  port: String.to_integer(System.get_env("PGPORT", "5432")),
  database: System.get_env("KATHIKON_TEST_DB", "kathikon_test"),
  pool_size: 20,
  queue_target: 5_000,
  log: false

# KATHIKON_TEST_STORAGE=ecto runs the whole suite on the Ecto backend. The
# repo must be running before Kathikon, so the test helper starts both.
if System.get_env("KATHIKON_TEST_STORAGE") == "ecto" do
  config :kathikon,
    autostart: false,
    storage_backend: Kathikon.Storage.Ecto
end
