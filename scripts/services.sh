#!/usr/bin/env bash
# Start / stop / check the engine servers used by the ETL tool.
#   scripts/services.sh start|stop|status [mongodb|hive|all]
# PostgreSQL is managed by the system (systemd) and only checked here.
set -uo pipefail
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$PROJECT_DIR/scripts/env.sh"

RUN_DIR="$NASA_ETL_HOME/run"
mkdir -p "$RUN_DIR" "$NASA_ETL_HOME/mongo/db" "$NASA_ETL_HOME/mongo/log" "$NASA_ETL_HOME/hive/logs"

port_open() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }

mongo_start() {
  if port_open 27017; then echo "MongoDB      already running"; return; fi
  "$MONGO_HOME/bin/mongod" --dbpath "$NASA_ETL_HOME/mongo/db" --bind_ip 127.0.0.1 --port 27017 \
      --logpath "$NASA_ETL_HOME/mongo/log/mongod.log" --logappend \
      --pidfilepath "$RUN_DIR/mongod.pid" --fork >/dev/null \
    && echo "MongoDB      started (port 27017)" || echo "MongoDB      FAILED - see $NASA_ETL_HOME/mongo/log/mongod.log"
}
mongo_stop() {
  if [[ -f "$RUN_DIR/mongod.pid" ]] && kill "$(cat "$RUN_DIR/mongod.pid")" 2>/dev/null; then
    # wait for the clean shutdown, otherwise an immediate `start` sees the old
    # process still listening and skips the start
    for _ in $(seq 1 60); do port_open 27017 || break; sleep 1; done
    rm -f "$RUN_DIR/mongod.pid"; echo "MongoDB      stopped"
  else echo "MongoDB      not running"; fi
}

hive_start() {
  if port_open 10000; then echo "HiveServer2  already running"; return; fi
  # the embedded Derby metastore lives in the working directory -> start from there
  (cd "$NASA_ETL_HOME/hive" && nohup "$HIVE_HOME/bin/hive" --service hiveserver2 \
      > "$NASA_ETL_HOME/hive/logs/hiveserver2.out" 2>&1 & echo $! > "$RUN_DIR/hiveserver2.pid")
  printf "HiveServer2  starting"
  for _ in $(seq 1 120); do
    if port_open 10000; then echo " - ready (port 10000)"; return; fi
    if ! kill -0 "$(cat "$RUN_DIR/hiveserver2.pid")" 2>/dev/null && ! pgrep -f "$HS2_CLASS" >/dev/null; then
      echo " - FAILED, see $NASA_ETL_HOME/hive/logs/hiveserver2.out"; return 1; fi
    printf "."; sleep 2
  done
  echo " - still not listening after 240 s, see $NASA_ETL_HOME/hive/logs/hiveserver2.out"; return 1
}
HS2_CLASS="org.apache.hive.service.server.HiveServer2"
hive_stop() {
  # the bin/hive launcher forks the JVM, so match the HiveServer2 main class
  if pkill -f "$HS2_CLASS"; then
    for _ in $(seq 1 30); do port_open 10000 || break; sleep 1; done
    rm -f "$RUN_DIR/hiveserver2.pid"; echo "HiveServer2  stopped"
  else echo "HiveServer2  not running"; fi
}

status() {
  port_open 5432  && echo "PostgreSQL   up"   || echo "PostgreSQL   DOWN (sudo service postgresql start)"
  port_open 27017 && echo "MongoDB      up"   || echo "MongoDB      down"
  port_open 10000 && echo "HiveServer2  up"   || echo "HiveServer2  down"
  echo "Pig, MapReduce  no server needed (the tool starts their JVM for each run)"
}

action="${1:-status}"; target="${2:-all}"
rc=0
case "$action" in
  # `if` (not `[[ ]] && cmd`): a skipped engine must not make the script return 1
  start)  if [[ $target == all || $target == mongodb ]]; then mongo_start || rc=1; fi
          if [[ $target == all || $target == hive ]];    then hive_start  || rc=1; fi ;;
  stop)   if [[ $target == all || $target == mongodb ]]; then mongo_stop  || rc=1; fi
          if [[ $target == all || $target == hive ]];    then hive_stop   || rc=1; fi ;;
  status) status ;;
  *) echo "usage: $0 start|stop|status [mongodb|hive|all]"; exit 1 ;;
esac
exit $rc
