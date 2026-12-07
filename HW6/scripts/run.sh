#!/bin/sh
set -eu
hw6_dir=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
repo_dir=$(dirname "$hw6_dir")
cd "$repo_dir"
if [ -z "${JAVA_HOME:-}" ]; then
    if [ -x "$repo_dir/HW4/.runtime/native/java/Contents/Home/bin/java" ]; then
        JAVA_HOME="$repo_dir/HW4/.runtime/native/java/Contents/Home"
    else
        JAVA_HOME=$(/usr/libexec/java_home -v 17)
    fi
fi
export JAVA_HOME
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$hw6_dir/.venv/bin/python"
mkdir -p "$hw6_dir/.runtime/jars" "$hw6_dir/logs"
jar="$hw6_dir/.runtime/jars/iceberg-spark-runtime-3.5_2.12-1.7.2.jar"
if [ ! -s "$jar" ]; then
    curl -fL --retry 2 https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.7.2/iceberg-spark-runtime-3.5_2.12-1.7.2.jar -o "$jar.tmp"
    mv "$jar.tmp" "$jar"
fi
exec "$hw6_dir/.venv/bin/python" "$hw6_dir/scripts/pipeline.py" \
    --input "$repo_dir/HW3/it_vacancies_2024.csv" "$@"
