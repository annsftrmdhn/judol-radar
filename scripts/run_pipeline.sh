#!/usr/bin/env bash
# Jalankan pipeline Judol Radar, seluruhnya atau per tahap.
#
#   bash scripts/run_pipeline.sh                      # semua tahap (tanpa YouTube dan tanpa Kafka)
#   bash scripts/run_pipeline.sh --stage clean        # satu tahap
#   bash scripts/run_pipeline.sh --with-youtube       # ikut ambil komentar YouTube (butuh YOUTUBE_API_KEY)
#   bash scripts/run_pipeline.sh --synthetic 20000    # pakai 20.000 komentar sintetis (tanpa API key)
#   bash scripts/run_pipeline.sh --rows 500000        # jumlah transaksi simulasi (default 2.000.000)
#   RUN_IN_DOCKER=1 bash scripts/run_pipeline.sh      # jalankan lewat container app (docker compose)
#
# Tahap: generate, collect, stream, spark_stream, clean, features, validate_silver, classify, risk, trends,
#        validate_gold, evaluate, load
set -euo pipefail

cd "$(dirname "$0")/.."

STAGE="all"; ROWS=2000000; LINES=500000; SYNTHETIC=0; WITH_YOUTUBE=0; STREAM_LIMIT="${STREAM_LIMIT:-20000}"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --stage) STAGE="$2"; shift 2 ;;
    --rows) ROWS="$2"; shift 2 ;;
    --lines) LINES="$2"; shift 2 ;;
    --synthetic) SYNTHETIC="$2"; shift 2 ;;
    --with-youtube) WITH_YOUTUBE=1; shift ;;
    -h|--help) sed -n '2,13p' "$0"; exit 0 ;;
    *) echo "Argumen tidak dikenal: $1"; exit 1 ;;
  esac
done

if [[ -f .env ]]; then set -a; source .env; set +a; fi

if [[ "${RUN_IN_DOCKER:-0}" == "1" ]]; then
  PY=(docker compose exec -T app python)
elif [[ -x .venv/bin/python ]]; then
  PY=(.venv/bin/python)
else
  PY=(python3)
fi

log() { echo; echo "=== $* ==="; }

stage_generate() {
  log "generate: transaksi ($ROWS baris) dan log akses ($LINES baris) simulasi"
  "${PY[@]}" ingestion/transaction_generator.py --rows "$ROWS"
  "${PY[@]}" ingestion/access_log_generator.py --lines "$LINES"
  if [[ "$SYNTHETIC" -gt 0 ]]; then
    "${PY[@]}" ingestion/youtube_collector.py --synthetic "$SYNTHETIC"
  fi
}
stage_collect() {
  if [[ -z "${YOUTUBE_API_KEY:-}" ]]; then
    echo "[collect] YOUTUBE_API_KEY belum diisi, dilewati"; return 0
  fi
  log "collect: komentar YouTube"
  if [[ -f ingestion/video_ids.txt ]]; then
    "${PY[@]}" ingestion/youtube_collector.py --video-file ingestion/video_ids.txt --max-per-video 2000
  else
    "${PY[@]}" ingestion/youtube_collector.py --trending --region ID --max-videos 30 --max-per-video 1000
  fi
}
stage_stream() {
  log "stream: producer -> Kafka -> consumer -> bronze/stream (demo velocity)"
  local gid="demo-$(date +%s)"
  "${PY[@]}" ingestion/kafka_consumer.py --sources transactions --group-id "$gid" --from-beginning \
      --idle-timeout 20 --batch-seconds 5 &
  local cpid=$!
  # Spark Structured Streaming membaca topik yang sama (consumer group sendiri) dan menulis ke gold + PostgreSQL
  "${PY[@]}" processing/spark_streaming.py --source transactions --timeout "${SPARK_STREAM_SECONDS:-120}" --postgres &
  local spid=$!
  sleep 8
  "${PY[@]}" ingestion/kafka_producer.py --source transactions --rate 2000 --limit "$STREAM_LIMIT"
  wait "$cpid"
  wait "$spid" || true
}
stage_spark_stream() {
  log "spark_stream: Kafka -> Spark Structured Streaming -> gold/stream_* dan PostgreSQL"
  # Jalankan stage stream (producer) di terminal lain atau sebelum ini; --available-now memproses semua pesan lalu berhenti.
  "${PY[@]}" processing/spark_streaming.py --available-now --postgres
}
stage_clean()           { log "clean: bronze -> silver (Spark)";      "${PY[@]}" processing/spark_cleaning.py; }
stage_features()        { log "features: fitur silver (Spark)";       "${PY[@]}" processing/feature_engineering.py; }
stage_validate_silver() { log "validasi silver";                      "${PY[@]}" processing/data_validation.py --layer silver; }
stage_classify()        { log "klasifikasi komentar (Spark MLlib)";   "${PY[@]}" analytics/comment_classifier.py ${MANUAL_LABELS:+--manual-labels "$MANUAL_LABELS"}; }
stage_risk()            { log "skor risiko transaksi (Spark)";        "${PY[@]}" analytics/transaction_risk_scoring.py; }
stage_trends()          { log "analisis tren (Spark)";                "${PY[@]}" analytics/trend_analysis.py; }
stage_validate_gold()   { log "validasi gold";                        "${PY[@]}" processing/data_validation.py --layer gold; }
stage_evaluate()        { log "evaluasi model";                       "${PY[@]}" analytics/model_evaluation.py ${MANUAL_LABELS:+--manual-labels "$MANUAL_LABELS"}; }
stage_load()            { log "muat gold ke PostgreSQL";              "${PY[@]}" warehouse/load_gold_data.py --init; }

run() { "stage_$1"; }

case "$STAGE" in
  all)
    run generate
    [[ "$WITH_YOUTUBE" -eq 1 ]] && run collect
    for s in clean features validate_silver classify risk trends validate_gold evaluate load; do run "$s"; done
    echo; echo "Pipeline selesai. Dashboard: http://localhost:3000 (Metabase)" ;;
  generate|collect|stream|spark_stream|clean|features|validate_silver|classify|risk|trends|validate_gold|evaluate|load)
    run "$STAGE" ;;
  *) echo "Tahap tidak dikenal: $STAGE"; exit 1 ;;
esac
