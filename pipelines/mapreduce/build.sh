#!/bin/bash
# Compiles the MapReduce pipeline into build/logetl-mr.jar (needs only the JDK and Hadoop).
set -e
cd "$(dirname "${BASH_SOURCE[0]}")"
source ../../conf/env.sh
rm -rf build && mkdir -p build/classes
javac -Xlint:-options -source 8 -target 8 -cp "$(hadoop classpath)" -d build/classes src/logetl/*.java
jar cf build/logetl-mr.jar -C build/classes .
echo "built $(pwd)/build/logetl-mr.jar"
