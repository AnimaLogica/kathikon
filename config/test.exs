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

# The Ecto backend tests run against one database, chosen with
# KATHIKON_TEST_ADAPTER=postgres|mysql|sqlite (default postgres).
#
#   * PostgreSQL: PGUSER, PGPASSWORD, PGHOST, PGPORT and KATHIKON_TEST_DB.
#   * MySQL 8: MYSQL_USER, MYSQL_PASSWORD, MYSQL_HOST, MYSQL_PORT and KATHIKON_TEST_DB.
#   * SQLite: KATHIKON_TEST_SQLITE_PATH, a file that is recreated on every run.
test_adapter = System.get_env("KATHIKON_TEST_ADAPTER", "postgres")

{test_repo, test_repo_config} =
  case test_adapter do
    "postgres" ->
      {Kathikon.TestRepo.Postgres,
       [
         username: System.get_env("PGUSER", "postgres"),
         password: System.get_env("PGPASSWORD", "postgres"),
         hostname: System.get_env("PGHOST", "localhost"),
         port: String.to_integer(System.get_env("PGPORT", "5432")),
         database: System.get_env("KATHIKON_TEST_DB", "kathikon_test"),
         pool_size: 20,
         queue_target: 5_000,
         log: false
       ]}

    "mysql" ->
      {Kathikon.TestRepo.MySQL,
       [
         username: System.get_env("MYSQL_USER", "root"),
         password: System.get_env("MYSQL_PASSWORD"),
         hostname: System.get_env("MYSQL_HOST", "127.0.0.1"),
         port: String.to_integer(System.get_env("MYSQL_PORT", "3306")),
         database: System.get_env("KATHIKON_TEST_DB", "kathikon_test"),
         pool_size: 20,
         queue_target: 5_000,
         log: false
       ]}

    "sqlite" ->
      {Kathikon.TestRepo.SQLite,
       [
         database:
           System.get_env(
             "KATHIKON_TEST_SQLITE_PATH",
             Path.join(System.tmp_dir!(), "kathikon_test.db")
           ),
         pool_size: 5,
         journal_mode: :wal,
         busy_timeout: 30_000,
         queue_target: 5_000,
         log: false
       ]}
  end

config :kathikon, repo: test_repo, test_adapter: String.to_atom(test_adapter)
config :kathikon, test_repo, test_repo_config

# KATHIKON_TEST_STORAGE=ecto runs the whole suite on the Ecto backend. The
# repo must be running before Kathikon, so the test helper starts both.
if System.get_env("KATHIKON_TEST_STORAGE") == "ecto" do
  config :kathikon,
    autostart: false,
    storage_backend: Kathikon.Storage.Ecto
end
