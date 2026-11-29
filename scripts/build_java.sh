#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Compiles the Java parts of the Pig and MapReduce pipelines (JDK 8 javac,
# against the installed Hadoop / Pig jars) into $NASA_ETL_HOME/build:
#
#   nasa-mapreduce.jar   mapreduce/java/nasa/mr/*.java   (MapReduce jobs + job submitter)
#   nasa-pig.jar         pig/java/nasa/pig/*.java        (Pig script runner)
#
#   scripts/build_java.sh [mapreduce|pig|all]
#
# The Python pipelines call this automatically when a jar is missing or older
# than its sources, so running it by hand is optional.
# ---------------------------------------------------------------------------
set -euo pipefail
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$PROJECT_DIR/scripts/env.sh"

BUILD="$NASA_ETL_HOME/build"
mkdir -p "$BUILD"
HADOOP_CP="$(hadoop classpath)"

compile() {  # compile <name> <source dir> <extra classpath>
  local name="$1" src="$2" extra="$3" classes="$BUILD/$1-classes"
  local -a sources
  mapfile -d '' sources < <(find "$src" -name '*.java' -print0)
  rm -rf "$classes"; mkdir -p "$classes"
  javac -encoding UTF-8 -source 8 -target 8 -Xlint:-options -nowarn \
        -cp "$HADOOP_CP${extra:+:$extra}" -d "$classes" "${sources[@]}"
  jar cf "$BUILD/nasa-$name.jar.tmp" -C "$classes" .
  mv -f "$BUILD/nasa-$name.jar.tmp" "$BUILD/nasa-$name.jar"
  echo "built $BUILD/nasa-$name.jar (${#sources[@]} source files)"
}

target="${1:-all}"
case "$target" in
  mapreduce|all) compile mapreduce "$PROJECT_DIR/mapreduce/java" "" ;;&
  pig|all)
    pig_jar="$(ls "$PIG_HOME"/pig-*-core-h3.jar 2>/dev/null | head -1)"
    [[ -n "$pig_jar" ]] || { echo "Pig not found in PIG_HOME=$PIG_HOME (run scripts/setup_wsl.sh)" >&2; exit 1; }
    compile pig "$PROJECT_DIR/pig/java" "$pig_jar" ;;
  mapreduce) ;;
  *) echo "usage: $0 [mapreduce|pig|all]" >&2; exit 1 ;;
esac
