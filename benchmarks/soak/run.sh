#!/usr/bin/env bash
# Profiles a built warpsync-server under the soak load. Linux, Docker and Node 22 or later.
#
# usage: run.sh <plain|perf|heaptrack> <path to warpsync-server>
set -euo pipefail

tool="$1"
server="$(realpath "$2")"
cd "$(dirname "$0")"
out="$PWD/out"
mkdir -p "$out"
export DATABASE_URL=postgres://postgres:soak@127.0.0.1:55432/postgres

docker run --rm -d --name warpsync-soak-pg -e POSTGRES_PASSWORD=soak -p 55432:5432 postgres:18 \
  -c shared_preload_libraries=pg_stat_statements -c fsync=off >/dev/null
trap 'docker rm -f warpsync-soak-pg >/dev/null' EXIT
psql_in_container() { docker exec -i warpsync-soak-pg psql -h 127.0.0.1 -U postgres -v ON_ERROR_STOP=1 -q "$@"; }
for _ in $(seq 60); do PGPASSWORD=soak psql_in_container -c 'SELECT 1' >/dev/null 2>&1 && break; sleep 1; done
psql_in_container < schema.sql

case "$tool" in
  plain | perf) "$server" --config warpsync.json > "$out/server.log" 2>&1 & ;;
  heaptrack) heaptrack -o "$out/heap" "$server" --config warpsync.json > "$out/server.log" 2>&1 & ;;
  *) echo "unknown tool: $tool" >&2; exit 1 ;;
esac
job=$!
curl -fsS --retry 60 --retry-delay 1 --retry-all-errors http://127.0.0.1:4040/readyz >/dev/null
pid="$(pgrep -nx warpsync-server)"
if [[ "$tool" == perf ]]; then
  sudo perf record -q -F 199 --call-graph fp -p "$pid" -o "$out/perf.data" &
  perf_job=$!
fi

status=0
node soak.mjs "$pid" || status=$?

if [[ "$tool" == perf ]]; then
  sudo pkill -INT -x perf || true
  wait "$perf_job" || true
  sudo chown "$USER" "$out/perf.data"
fi
kill -TERM "$pid"
wait "$job" || true
echo "--- warnings and errors logged by the server"
grep -E 'WARN|ERROR' "$out/server.log" | sed -E 's/^\S+ *//' | sort | uniq -c | sort -rn | head -20 || true
exit "$status"
