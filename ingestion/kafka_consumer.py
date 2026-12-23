"""Konsumsi topik Kafka lalu mendarat sebagai file micro-batch di lapisan bronze.

    python ingestion/kafka_consumer.py                       # semua topik, jalan terus
    python ingestion/kafka_consumer.py --sources transactions --idle-timeout 30

Setiap batch ditulis ke data/bronze/<sumber>/stream/dt=YYYY-MM-DD/batch_<waktu>_<no>.<jsonl|log>
dan diunggah ke OCI Object Storage kalau STORAGE_BACKEND=oci. Batch ditutup kalau sudah
--batch-size pesan atau --batch-seconds detik. Job Spark (spark_cleaning.py) membaca batch
ini bersama data bronze hasil collector.
"""
import argparse
import sys
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config import kafka_config, oci_config  # noqa: E402

EXT = {"comments": "jsonl", "transactions": "jsonl", "access_logs": "log"}


def land_batch(source, lines, seq):
    """Tulis satu micro-batch ke bronze. Return path file."""
    now = datetime.now()
    out_dir = oci_config.local_path("bronze", source, "stream", f"dt={now:%Y-%m-%d}")
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"batch_{now:%Y%m%d_%H%M%S}_{seq:05d}.{EXT[source]}"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    oci_config.publish(path, "bronze")
    return path


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sources", nargs="*", default=list(kafka_config.TOPICS), choices=list(kafka_config.TOPICS))
    ap.add_argument("--group-id", default="judol-bronze-lander")
    ap.add_argument("--batch-size", type=int, default=5000)
    ap.add_argument("--batch-seconds", type=float, default=10.0)
    ap.add_argument("--idle-timeout", type=float, default=0, help="berhenti kalau tidak ada pesan N detik (0 = terus)")
    ap.add_argument("--max-messages", type=int, default=0)
    ap.add_argument("--from-beginning", action="store_true")
    ap.add_argument("--bootstrap", default=kafka_config.BOOTSTRAP_SERVERS)
    args = ap.parse_args(argv)

    from kafka import KafkaConsumer

    topics = [kafka_config.TOPICS[s] for s in args.sources]
    consumer = KafkaConsumer(
        *topics, bootstrap_servers=args.bootstrap, group_id=args.group_id,
        auto_offset_reset="earliest" if args.from_beginning else "latest",
        enable_auto_commit=True, consumer_timeout_ms=1000)
    print("Mendengarkan:", ", ".join(topics))

    buffers, started, seq, total = defaultdict(list), {}, defaultdict(int), 0
    last_msg = time.time()
    try:
        while True:
            got = False
            for msg in consumer:  # keluar tiap 1 detik tanpa pesan (consumer_timeout_ms)
                got = True
                last_msg = time.time()
                source = kafka_config.SOURCE_BY_TOPIC[msg.topic]
                buffers[source].append(msg.value.decode("utf-8"))
                started.setdefault(source, time.time())
                total += 1
                if len(buffers[source]) >= args.batch_size:
                    break
                if args.max_messages and total >= args.max_messages:
                    break
            for source in list(buffers):
                due = time.time() - started[source] >= args.batch_seconds
                if buffers[source] and (len(buffers[source]) >= args.batch_size or due or
                                        (args.max_messages and total >= args.max_messages)):
                    seq[source] += 1
                    path = land_batch(source, buffers[source], seq[source])
                    print(f"batch {source}: {len(buffers[source]):,} pesan -> {path}")
                    buffers[source], started[source] = [], time.time()
            if args.max_messages and total >= args.max_messages:
                break
            if args.idle_timeout and not got and time.time() - last_msg >= args.idle_timeout:
                break
    finally:
        for source, lines in buffers.items():  # sisa buffer
            if lines:
                seq[source] += 1
                print(f"batch akhir {source}: {len(lines):,} pesan -> {land_batch(source, lines, seq[source])}")
        consumer.close()
    print(f"Selesai: {total:,} pesan diterima")
    return total


if __name__ == "__main__":
    main()
