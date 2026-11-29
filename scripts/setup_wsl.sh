#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# One-time environment setup (run inside WSL / Linux, no sudo needed).
#
#   * downloads the two official NASA HTTP log files and decompresses them
#     (decompression is the only thing we do to the dataset)
#   * installs MongoDB 8.0, Apache Hive 4.0.1 and Apache Pig 0.18.0 (tarballs)
#     under $NASA_ETL_HOME/opt
#   * initialises the Hive metastore (embedded Derby)
#   * compiles the MapReduce jobs and the Pig runner (scripts/build_java.sh)
#   * creates the Python virtual-env with the client libraries
#   * creates the PostgreSQL reporting database and applies sql/schema.sql
#
# Re-running the script is safe: every step is skipped when already done.
# Existing Hadoop install is reused (HADOOP_HOME / JAVA_HOME from ~/.bashrc).
# ---------------------------------------------------------------------------
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$PROJECT_DIR/scripts/env.sh"

MONGO_VERSION="8.0.12"
MONGO_TGZ="mongodb-linux-x86_64-ubuntu2404-${MONGO_VERSION}.tgz"
HIVE_VERSION="4.0.1"
HIVE_TGZ="apache-hive-${HIVE_VERSION}-bin.tar.gz"
PIG_VERSION="0.18.0"
PIG_TGZ="pig-${PIG_VERSION}.tar.gz"

mkdir -p "$NASA_ETL_HOME"/{data,opt,downloads,mongo/db,mongo/log,hive/warehouse,hive/scratch,hive/logs,hive/staging,run}

log() { printf '\n==> %s\n' "$*"; }

fetch() {  # fetch URL DEST  (resumable, skipped if already complete)
  local url="$1" dest="$2"
  if [[ -s "$dest" && ! -e "$dest.part" ]]; then echo "   already downloaded: $(basename "$dest")"; return; fi
  touch "$dest.part"
  curl -fL --retry 5 -C - -o "$dest" "$url"
  rm -f "$dest.part"
}

# 1. dataset ---------------------------------------------------------------
log "NASA HTTP logs"
for f in NASA_access_log_Jul95 NASA_access_log_Aug95; do
  fetch "https://ita.ee.lbl.gov/traces/$f.gz" "$NASA_ETL_HOME/downloads/$f.gz"
  if [[ ! -s "$NASA_ETL_HOME/data/$f" ]]; then
    gzip -dc "$NASA_ETL_HOME/downloads/$f.gz" > "$NASA_ETL_HOME/data/$f"
  fi
  echo "   $f: $(wc -l < "$NASA_ETL_HOME/data/$f") lines"
done

# 2. MongoDB ---------------------------------------------------------------
log "MongoDB $MONGO_VERSION"
if [[ ! -x "$MONGO_HOME/bin/mongod" ]]; then
  fetch "https://fastdl.mongodb.org/linux/$MONGO_TGZ" "$NASA_ETL_HOME/downloads/$MONGO_TGZ"
  tar -xzf "$NASA_ETL_HOME/downloads/$MONGO_TGZ" -C "$NASA_ETL_HOME/opt"
  ln -sfn "$NASA_ETL_HOME/opt/${MONGO_TGZ%.tgz}" "$MONGO_HOME"
fi
"$MONGO_HOME/bin/mongod" --version | head -1

# 3. Hive ------------------------------------------------------------------
log "Apache Hive $HIVE_VERSION"
if [[ ! -x "$HIVE_HOME/bin/hive" ]]; then
  fetch "https://archive.apache.org/dist/hive/hive-$HIVE_VERSION/$HIVE_TGZ" "$NASA_ETL_HOME/downloads/$HIVE_TGZ"
  tar -xzf "$NASA_ETL_HOME/downloads/$HIVE_TGZ" -C "$NASA_ETL_HOME/opt"
  ln -sfn "$NASA_ETL_HOME/opt/apache-hive-$HIVE_VERSION-bin" "$HIVE_HOME"
fi
# hive-site.xml is generated from the template so that all paths point into $NASA_ETL_HOME
sed "s#@NASA_ETL_HOME@#$NASA_ETL_HOME#g" "$PROJECT_DIR/hive/conf/hive-site.xml.template" > "$HIVE_HOME/conf/hive-site.xml"
cp "$PROJECT_DIR/hive/conf/hive-env.sh" "$HIVE_HOME/conf/hive-env.sh"
if [[ ! -d "$NASA_ETL_HOME/hive/metastore_db" ]]; then
  (cd "$NASA_ETL_HOME/hive" && "$HIVE_HOME/bin/schematool" -dbType derby -initSchema)
fi

# 3b. Pig (the Hadoop-3 build: pig-<v>.tar.gz, not pig-<v>-hadoop2.tar.gz) ---
log "Apache Pig $PIG_VERSION"
if ! ls "$PIG_HOME"/pig-*-core-h3.jar >/dev/null 2>&1; then
  fetch "https://archive.apache.org/dist/pig/pig-$PIG_VERSION/$PIG_TGZ" "$NASA_ETL_HOME/downloads/$PIG_TGZ"
  tar -xzf "$NASA_ETL_HOME/downloads/$PIG_TGZ" -C "$NASA_ETL_HOME/opt"
  ln -sfn "$NASA_ETL_HOME/opt/pig-$PIG_VERSION" "$PIG_HOME"
fi
"$PIG_HOME/bin/pig" -version 2>/dev/null | head -1

# 3c. Java parts of the Pig and MapReduce pipelines ------------------------
log "Building the MapReduce jobs and the Pig runner"
bash "$PROJECT_DIR/scripts/build_java.sh" all

# 4. Python venv -----------------------------------------------------------
log "Python virtual environment"
if [[ ! -x "$NASA_ETL_HOME/venv/bin/python" ]]; then
  python3 -m venv "$NASA_ETL_HOME/venv"
fi
"$NASA_ETL_HOME/venv/bin/pip" install -q --upgrade pip
"$NASA_ETL_HOME/venv/bin/pip" install -q -r "$PROJECT_DIR/requirements.txt"

# 5. PostgreSQL reporting DB ----------------------------------------------
log "PostgreSQL database '$PGDATABASE'"
if ! psql -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname='$PGDATABASE'" | grep -q 1; then
  createdb "$PGDATABASE"
fi
psql -q -v ON_ERROR_STOP=1 -d "$PGDATABASE" -f "$PROJECT_DIR/sql/schema.sql"

log "Setup complete. Start the engines with: scripts/services.sh start"
