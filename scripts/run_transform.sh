#!/usr/bin/env bash

set -euo pipefail

BASE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

VENV_DIR="$BASE_DIR/.venv"

BATCH_DATE="${1:?Usage: run_transform.sh YYYY-MM-DD [hold_seconds]}"
HOLD_SECONDS="${2:-0}"

export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$VENV_DIR/bin/python"

log() {
    echo "$(date '+%Y-%m-%d %H:%M:%S') | $*"
}

if [[ ! -x "$VENV_DIR/bin/spark-submit" ]]; then
    log "ERROR: spark-submit not found"
    exit 1
fi

if [[ ! "$HOLD_SECONDS" =~ ^[0-9]+$ ]]; then
    log "ERROR: Invalid hold duration"
    exit 1
fi

log "Starting PySpark transformation"
log "Batch date: $BATCH_DATE"
log "Hold seconds: $HOLD_SECONDS"

if "$VENV_DIR/bin/spark-submit" \
    --master 'local[2]' \
    --driver-memory 1g \
    "$BASE_DIR/jobs/transform.py" \
    --batch-date "$BATCH_DATE" \
    --hold "$HOLD_SECONDS"
then
    log "Transformation completed successfully"
else
    STATUS=$?
    log "ERROR: Transformation failed with exit code $STATUS"
    exit "$STATUS"
fi

