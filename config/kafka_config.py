"""Konfigurasi Kafka: alamat broker, nama topik, dan kolom kunci jawaban yang dibuang saat streaming."""
import os

from config import env  # noqa: F401  (memuat .env)

# Dari host/VM: localhost:29092. Dari dalam container compose: kafka:9092 (diatur di docker-compose.yml).
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")

TOPICS = {
    "comments": os.getenv("KAFKA_TOPIC_COMMENTS", "judol.comments"),
    "transactions": os.getenv("KAFKA_TOPIC_TRANSACTIONS", "judol.transactions"),
    "access_logs": os.getenv("KAFKA_TOPIC_ACCESS_LOGS", "judol.access_logs"),
}
SOURCE_BY_TOPIC = {topic: name for name, topic in TOPICS.items()}

# Kolom kunci jawaban pada data simulasi. Tidak ikut dikirim ke Kafka supaya
# streaming mensimulasikan data tanpa label (pakai --keep-labels kalau memang perlu).
GROUND_TRUTH_COLUMNS = {"is_suspicious", "pattern", "true_label"}

# Kunci partisi per sumber data (None = tanpa kunci)
PARTITION_KEY = {"comments": "video_id", "transactions": "receiver_id", "access_logs": None}
