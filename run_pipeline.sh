#!/usr/bin/env bash
#
# run_pipeline.sh
# ----------------
# Orchestrates the full data pipeline end to end:
#   1. Generate synthetic raw data
#   2. Bronze ingest
#   3. Silver clean (+ quarantine)
#   4. Data quality gate  (pipeline stops here if quality is too low)
#   5. Gold metrics
#
# Every step is logged to logs/pipeline_<timestamp>.log with timestamps,
# and the script exits immediately (set -e) if any step fails, so a
# broken upstream step never silently produces bad downstream data.
#
# Usage:
#   ./run_pipeline.sh                 # full run with default row count
#   ./run_pipeline.sh --rows 100000   # smaller/faster run
#   ./run_pipeline.sh --skip-generate # reuse existing raw data

set -euo pipefail

# ---- config ---------------------------------------------------------------
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

ROWS=200000
SKIP_GENERATE=false
DQ_THRESHOLD=0.05

LOG_DIR="$SCRIPT_DIR/logs"
mkdir -p "$LOG_DIR"
TIMESTAMP="$(date +%Y%m%d_%H%M%S)"
LOG_FILE="$LOG_DIR/pipeline_${TIMESTAMP}.log"

# ---- arg parsing ------------------------------------------------------------
while [[ $# -gt 0 ]]; do
  case "$1" in
    --rows)
      ROWS="$2"
      shift 2
      ;;
    --skip-generate)
      SKIP_GENERATE=true
      shift
      ;;
    --dq-threshold)
      DQ_THRESHOLD="$2"
      shift 2
      ;;
    *)
      echo "Unknown argument: $1"
      exit 1
      ;;
  esac
done

# ---- helpers ----------------------------------------------------------------
log() {
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*" | tee -a "$LOG_FILE"
}

run_step() {
  local step_name="$1"
  shift
  log "STARTING: $step_name"
  local start_time
  start_time=$(date +%s)

  if "$@" >> "$LOG_FILE" 2>&1; then
    local end_time elapsed
    end_time=$(date +%s)
    elapsed=$((end_time - start_time))
    log "COMPLETED: $step_name (${elapsed}s)"
  else
    local exit_code=$?
    log "FAILED: $step_name (exit code $exit_code). See $LOG_FILE for details."
    echo "Pipeline aborted. Check $LOG_FILE"
    exit "$exit_code"
  fi
}

# ---- pipeline ----------------------------------------------------------------
log "=============================================="
log "PIPELINE RUN STARTED (rows=$ROWS, dq_threshold=$DQ_THRESHOLD)"
log "=============================================="

cd "$SCRIPT_DIR/scripts"

if [ "$SKIP_GENERATE" = false ]; then
  run_step "01_generate_data" python3 01_generate_data.py --rows "$ROWS" --out ../data/raw/events.csv
else
  log "SKIPPED: 01_generate_data (--skip-generate passed)"
fi

run_step "02_bronze_ingest" python3 02_bronze_ingest.py --input ../data/raw/events.csv --output ../data/bronze/events

run_step "03_silver_clean" python3 03_silver_clean.py \
  --input ../data/bronze/events \
  --output ../data/silver/events \
  --quarantine ../data/quarantine/events

run_step "04_data_quality_gate" python3 05_data_quality_report.py \
  --quarantine ../data/quarantine/events \
  --silver ../data/silver/events \
  --threshold "$DQ_THRESHOLD"

run_step "05_gold_metrics" python3 04_gold_metrics.py \
  --input ../data/silver/events \
  --output-dir ../data/gold

log "=============================================="
log "PIPELINE RUN COMPLETE. Log saved to $LOG_FILE"
log "=============================================="

echo ""
echo "Done. Full log: $LOG_FILE"
