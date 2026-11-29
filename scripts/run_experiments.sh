#!/usr/bin/env bash
# Batch-size sweep: runs every given pipeline once per batch size on the full
# dataset (same input, same batch size for all pipelines within an experiment),
# then prints the runtime table from PostgreSQL.
#
#   scripts/run_experiments.sh                       # defaults below
#   PIPELINES="mongodb hive" SIZES="50000 100000 500000" scripts/run_experiments.sh
#   REPEAT=3 SIZES=100000 scripts/run_experiments.sh # 3 runs per configuration (report the median)
set -euo pipefail
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$PROJECT_DIR/scripts/env.sh"
cd "$PROJECT_DIR"

PIPELINES="${PIPELINES:-pig mapreduce mongodb hive}"
SIZES="${SIZES:-50000 100000 250000 500000}"
REPEAT="${REPEAT:-1}"
# EXCLUSIVE=1: only the engine under test is running during a run.  mongod
# (~2 GB cache), HiveServer2 (2 GB heap) and the Pig / MapReduce JVMs (2 GB
# heap) otherwise compete for the WSL VM's memory: swapping adds large noise.
EXCLUSIVE="${EXCLUSIVE:-1}"
STARTED="$(date -u '+%Y-%m-%d %H:%M:%S+00')"

isolate() {  # isolate <pipeline>: stop the other engine(s), start the needed one (not timed)
  [[ "$EXCLUSIVE" == 1 ]] || return 0
  case "$1" in
    mongodb) bash scripts/services.sh stop hive;    bash scripts/services.sh start mongodb ;;
    hive)    bash scripts/services.sh stop mongodb; bash scripts/services.sh start hive ;;
    *)       bash scripts/services.sh stop all ;;   # pig / mapreduce: their own JVM per run
  esac >/dev/null
  sleep 3   # let the stopped engines release their memory
}

for size in $SIZES; do
  for p in $PIPELINES; do
    for i in $(seq 1 "$REPEAT"); do
      echo "=== $p  batch size $size  (run $i/$REPEAT) ==="
      isolate "$p"
      ./nasa-etl --pipeline "$p" --batch-size "$size" | tail -3
    done
  done
done
[[ "$EXCLUSIVE" == 1 ]] && bash scripts/services.sh start all >/dev/null

psql -X -d "$PGDATABASE" <<SQL
\echo
\echo Runs of this experiment (started after $STARTED)
SELECT pipeline, batch_size, num_batches, round(avg_batch_size::numeric, 2) AS avg_batch,
       round(runtime_seconds::numeric, 1) AS runtime_s, round(ingest_seconds::numeric, 1) AS ingest_s,
       round(query_seconds::numeric, 1) AS query_s, round(load_seconds::numeric, 2) AS load_s,
       malformed_records AS malformed
FROM runs
WHERE status = 'SUCCESS' AND started_at >= '$STARTED'
ORDER BY batch_size, pipeline;
SQL
