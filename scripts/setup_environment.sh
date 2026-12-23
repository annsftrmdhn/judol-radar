#!/usr/bin/env bash
# Siapkan lingkungan kerja di laptop atau VM.
#
#   bash scripts/setup_environment.sh            # venv Python + dependensi + .env + folder data
#   bash scripts/setup_environment.sh --docker   # sekaligus menyalakan docker compose dan menunggu siap
#
# Prasyarat: Python 3.10+, Java 17 (untuk Spark lokal di luar Docker), Docker (untuk --docker).
set -euo pipefail

cd "$(dirname "$0")/.."

if [[ ! -f .env ]]; then
  cp .env.example .env
  echo "[ok] .env dibuat dari .env.example. Isi YOUTUBE_API_KEY, POSTGRES_PASSWORD, dan kunci OCI bila perlu."
fi

mkdir -p data/sample data/bronze data/silver data/gold docs/testing docs/screenshots

if [[ ! -d .venv ]]; then
  python3 -m venv .venv
  echo "[ok] virtualenv .venv dibuat"
fi
.venv/bin/pip install -q --upgrade pip
.venv/bin/pip install -q -r requirements.txt
echo "[ok] dependensi Python terpasang"

if ! command -v java >/dev/null 2>&1; then
  echo "[peringatan] Java belum terpasang. Spark di luar Docker butuh Java 17 (Ubuntu: sudo apt install openjdk-17-jre-headless)."
fi

if [[ "${1:-}" == "--docker" ]]; then
  docker compose up -d
  echo "Menunggu container app siap (pemasangan Java dan dependensi, sekitar 2 sampai 4 menit)..."
  for _ in $(seq 1 60); do
    state=$(docker inspect -f '{{.State.Health.Status}}' judol-app 2>/dev/null || echo "starting")
    [[ "$state" == "healthy" ]] && break
    sleep 10
  done
  docker compose ps
  bash scripts/create_kafka_topics.sh
  echo "Jalankan pipeline: RUN_IN_DOCKER=1 bash scripts/run_pipeline.sh"
fi

echo "Selesai. Aktifkan venv dengan: source .venv/bin/activate"
