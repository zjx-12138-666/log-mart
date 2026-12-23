#!/usr/bin/env bash
set -euo pipefail
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HDFS_ROOT="${1:-/user/logmart}"
hdfs dfs -mkdir -p "$HDFS_ROOT/ods" "$HDFS_ROOT/dim" "$HDFS_ROOT/audit"
hdfs dfs -put -f "$PROJECT_ROOT/data/ods/access_log" "$HDFS_ROOT/ods/"
hdfs dfs -put -f "$PROJECT_ROOT/data/dim/articles.csv" "$HDFS_ROOT/dim/"
hdfs dfs -ls "$HDFS_ROOT/ods/access_log"
