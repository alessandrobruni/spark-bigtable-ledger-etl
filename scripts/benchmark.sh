#!/usr/bin/env bash
# Benchmark: the FULL job in six modes, alternating, N runs per mode (default 5):
# parallel or serial computations, each with the jdbc-batch, bulk-copy and parallel-bulk-copy methods.
# Same steps as benchmark.cmd, for Linux, macOS and Git Bash.
# Usage, from the repository root:
#   bash scripts/benchmark.sh [runs]              run the benchmark, then print the report
#   bash scripts/benchmark.sh report <session>    only print the report of an earlier session
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a                      # the application password

report() {  # session label
    # In Git Bash on Windows, MSYS_NO_PATHCONV and MSYS2_ARG_CONV_EXCL stop the shell from turning the
    # container paths below (/opt/..., /dev/stdin) into Windows paths. They do nothing on Linux and macOS.
    MSYS_NO_PATHCONV=1 MSYS2_ARG_CONV_EXCL='*' SQLCMDPASSWORD="$APP_DB_PASSWORD" \
        docker exec -i -e SQLCMDPASSWORD bt-ledger-sqlserver \
        /opt/mssql-tools18/bin/sqlcmd -S localhost -U ledger_app -C -d ledger -W -s "|" -v SESSION="$1" -i /dev/stdin \
        < scripts/benchmark-report.sql
}

if [ "${1:-}" = "report" ]; then
    report "${2:?usage: bash scripts/benchmark.sh report <session>}"
    exit 0
fi

RUNS="${1:-5}"
SESSION="$(date +%Y%m%d-%H%M%S)"              # one label for all the runs of this benchmark
LOGS="target/benchmark/$SESSION"
mkdir -p "$LOGS"

run() {  # mode label, force-serial value, write method, run number
    echo "  run $4/$RUNS $1"
    sh ./mvnw -q spring-boot:run \
        -Dspring-boot.run.arguments="mode=FULL bench=$1 bench.session=$SESSION --ledger.orchestration.force-serial=$2 --ledger.io.write-method=$3" \
        > "$LOGS/$1-$4.log" 2>&1 || { echo "Benchmark stopped: a run failed. See $LOGS/$1-$4.log"; exit 1; }
}

echo "Benchmark $SESSION: $RUNS runs per mode, alternating. Logs in $LOGS"
for i in $(seq 1 "$RUNS"); do
    run parallel-jdbc false jdbc-batch "$i"
    run serial-jdbc true jdbc-batch "$i"
    run parallel-bulk false bulk-copy "$i"
    run serial-bulk true bulk-copy "$i"
    run parallel-pbulk false parallel-bulk-copy "$i"
    run serial-pbulk true parallel-bulk-copy "$i"
done

echo
echo "Report (the first run of each mode is a warm-up, left out of the summary):"
report "$SESSION"
