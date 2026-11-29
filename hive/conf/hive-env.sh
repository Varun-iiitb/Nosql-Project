# Copied into $HIVE_HOME/conf by scripts/setup_wsl.sh
export HADOOP_HEAPSIZE=2048
# Force UTF-8 in HiveServer2 and in the local-mode MapReduce child JVMs it
# spawns (they inherit HADOOP_OPTS).  Without it a POSIX/ASCII default charset
# turns non-ASCII characters into '?' while rows are written.
export LANG=C.UTF-8 LC_ALL=C.UTF-8
case " ${HADOOP_OPTS:-} " in *" -Dfile.encoding=UTF-8 "*) ;; *) export HADOOP_OPTS="${HADOOP_OPTS:-} -Dfile.encoding=UTF-8";; esac
export HIVE_CONF_DIR="${HIVE_CONF_DIR:-$HIVE_HOME/conf}"
