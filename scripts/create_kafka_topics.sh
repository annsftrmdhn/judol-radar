#!/usr/bin/env bash
# Buat topik Kafka secara eksplisit (3 partisi, replikasi 1) di broker docker compose, lalu tampilkan hasilnya.
# Aman dijalankan berulang (--if-not-exists). Jalankan setelah `docker compose up -d`.
#
#   bash scripts/create_kafka_topics.sh
set -euo pipefail

cd "$(dirname "$0")/.."
# Git Bash di Windows mengubah path "/opt/..." menjadi path Windows; matikan konversi itu.
export MSYS_NO_PATHCONV=1
# Baca hanya variabel KAFKA_* dari .env (tanpa "source", supaya nilai lain seperti API key tidak dieksekusi atau tercetak).
if [[ -f .env ]]; then
  while IFS='=' read -r k v; do
    [[ "$k" == KAFKA_* ]] && export "$k=$(echo "$v" | tr -d '\r' | sed -E "s/^\s+//; s/^[\"']|[\"']$//g")"
  done < <(grep -E '^KAFKA_[A-Z_]+=' .env || true)
fi

PARTITIONS="${KAFKA_PARTITIONS:-3}"
TOPICS=("${KAFKA_TOPIC_COMMENTS:-judol.comments}" "${KAFKA_TOPIC_TRANSACTIONS:-judol.transactions}" "${KAFKA_TOPIC_ACCESS_LOGS:-judol.access_logs}")
KT=/opt/kafka/bin/kafka-topics.sh

for _ in $(seq 1 30); do   # tunggu broker siap
  docker exec judol-kafka "$KT" --bootstrap-server localhost:9092 --list >/dev/null 2>&1 && break
  sleep 2
done

for t in "${TOPICS[@]}"; do
  docker exec judol-kafka "$KT" --bootstrap-server localhost:9092 --create --if-not-exists \
    --topic "$t" --partitions "$PARTITIONS" --replication-factor 1
done
docker exec judol-kafka "$KT" --bootstrap-server localhost:9092 --describe | grep -E "^Topic:" || true
