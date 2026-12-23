#!/usr/bin/env bash
set -euo pipefail
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUN_DATE="${1:?Usage: scripts/cluster_submit.sh YYYY-MM-DD}"
PY_FILES="$(mktemp --suffix=.zip)"
trap 'rm -f "$PY_FILES"' EXIT
(
  cd "$PROJECT_ROOT/src"
  python3 -m zipfile -c "$PY_FILES" logmart
)
export PYTHONPATH="$PROJECT_ROOT/src${PYTHONPATH:+:$PYTHONPATH}"
spark-submit \
  --master yarn \
  --deploy-mode client \
  --properties-file "$PROJECT_ROOT/deploy/spark/spark-defaults.conf" \
  --py-files "$PY_FILES" \
  "$PROJECT_ROOT/scripts/run_daily.py" \
  --date "$RUN_DATE" \
  --data-dir "${LOGMART_DATA_DIR:-hdfs:///user/logmart}" \
  --master yarn \
  --write-tasks "${LOGMART_WRITE_TASKS:-32}" \
  --sink hbase
