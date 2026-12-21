#!/usr/bin/env bash
set -eu
mkdir -p target
jar cf target/chart.jar -C src chart/module.clj -C src chart/rollup.clj -C src chart/access.clj
"${RAMA_HOME:-/opt/rama}/rama" deploy --action launch --module chart.module/Chart \
  --jar target/chart.jar --tasks 4 --threads 4 --workers 1 --replicationFactor 1
