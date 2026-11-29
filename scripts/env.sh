# Shared environment for every script and for the Python tool (source it).
# Everything lives under NASA_ETL_HOME on the Linux file system (fast I/O,
# no spaces in paths - Hadoop/Hive dislike spaces).
export NASA_ETL_HOME="${NASA_ETL_HOME:-$HOME/nasa-etl}"

# Existing Hadoop + JDK 8 install (from ~/.bashrc); fall back to the lab layout.
export JAVA_HOME="${JAVA_HOME:-$HOME/hadoop-lab/jdk8}"
export HADOOP_HOME="${HADOOP_HOME:-$HOME/hadoop-lab/hadoop-3.4.3}"

export MONGO_HOME="$NASA_ETL_HOME/opt/mongodb"
export HIVE_HOME="$NASA_ETL_HOME/opt/hive"
export HIVE_CONF_DIR="$HIVE_HOME/conf"
export PIG_HOME="$NASA_ETL_HOME/opt/pig"
# Hadoop 3.4 no longer ships commons-collections 3.x, which Pig needs; Pig bundles it
export PIG_CLASSPATH="$PIG_HOME/lib/hadoop3-runtime/commons-collections-3.2.2.jar"

export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HIVE_HOME/bin:$PIG_HOME/bin:$MONGO_HOME/bin:$PATH"

# UTF-8 everywhere (Java engines default to ASCII under the POSIX locale)
export LANG=C.UTF-8 LC_ALL=C.UTF-8

# PostgreSQL reporting database (peer authentication as the current user)
export PGDATABASE="${PGDATABASE:-nasa_logs_etl}"
