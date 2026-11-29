#!/usr/bin/env bash
# Runs Kathikon's test suite against a database from docker-compose.yml.
#
#   scripts/test-db.sh <database> [ecto|default] [mix test args...]
#
# Databases: postgres14, postgres16, mysql80, mysql84, sqlite (needs no container).
# Mode `ecto` (the default) runs the whole suite on the Ecto backend. `default` runs the
# Ecto-specific tests and the storage contract with Mnesia as the default backend.
#
# Examples:
#   scripts/test-db.sh postgres16
#   scripts/test-db.sh mysql84 ecto --trace
#   scripts/test-db.sh mysql80 default
#   scripts/test-db.sh all          # every database, in ecto mode
set -euo pipefail

cd "$(dirname "$0")/.."

ECTO_FILES=(
  test/doctests/storage_ecto_test.exs
  test/kathikon/storage_contract_ecto_test.exs
  test/kathikon/storage_ecto_dialect_test.exs
  test/kathikon/storage_ecto_mysql_test.exs
  test/kathikon/storage_ecto_test.exs
  test/kathikon/uniqueness_test.exs
)

ALL_DATABASES=(postgres14 postgres16 mysql80 mysql84 sqlite)

run_one() {
  local database="$1" mode="$2"
  shift 2

  local adapter service
  case "$database" in
    postgres14 | postgres16)
      adapter=postgres
      service="$database"
      export PGHOST=127.0.0.1 PGUSER=postgres PGPASSWORD=postgres
      case "$database" in
        postgres14) export PGPORT=55414 ;;
        postgres16) export PGPORT=55416 ;;
      esac
      ;;
    mysql80 | mysql84)
      adapter=mysql
      service="$database"
      export MYSQL_HOST=127.0.0.1 MYSQL_USER=root
      unset MYSQL_PASSWORD
      case "$database" in
        mysql80) export MYSQL_PORT=33080 ;;
        mysql84) export MYSQL_PORT=33084 ;;
      esac
      ;;
    sqlite)
      adapter=sqlite
      service=""
      ;;
    *)
      echo "unknown database: $database (try: ${ALL_DATABASES[*]})" >&2
      exit 2
      ;;
  esac

  if [ -n "$service" ]; then
    echo "==> starting $service"
    docker compose up -d --wait "$service"
  fi

  echo "==> $database, $mode mode"
  export MIX_ENV=test KATHIKON_TEST_ADAPTER="$adapter"
  case "$mode" in
    ecto)
      KATHIKON_TEST_STORAGE=ecto mix test "$@"
      ;;
    default)
      KATHIKON_TEST_STORAGE="" mix test "${ECTO_FILES[@]}" "$@"
      ;;
    *)
      echo "unknown mode: $mode (use ecto or default)" >&2
      exit 2
      ;;
  esac
}

database="${1:-}"
mode="${2:-ecto}"

if [ -z "$database" ]; then
  sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'
  exit 2
fi

shift $(($# > 1 ? 2 : 1))

if [ "$database" = all ]; then
  for each in "${ALL_DATABASES[@]}"; do
    # A subshell keeps one database's variables out of the next run.
    (run_one "$each" "$mode" "$@")
  done
else
  run_one "$database" "$mode" "$@"
fi
