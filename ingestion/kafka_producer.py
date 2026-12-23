"""Alirkan data (komentar, transaksi, log) ke Kafka seolah masuk real-time.

Contoh:
    python ingestion/kafka_producer.py --source transactions --rate 500 --limit 20000
    python ingestion/kafka_producer.py --source comments --rate 20
    python ingestion/kafka_producer.py --source access_logs --rate 200

--rate adalah pesan per detik (0 = secepat mungkin). Kolom kunci jawaban (is_suspicious,
pattern, true_label) dibuang kecuali memakai --keep-labels, supaya streaming mensimulasikan
data tanpa label. Pesan komentar dan transaksi berformat JSON, pesan log berupa satu baris teks.
"""
import argparse
import csv
import glob
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config import kafka_config, oci_config  # noqa: E402

DEFAULT_GLOBS = {
    "comments": ("bronze", "comments", "**", "*.jsonl"),
    "transactions": ("bronze", "transactions", "*.csv"),
    "access_logs": ("bronze", "access_logs", "*.log"),
}


def find_files(source, path=None):
    pattern = path or str(oci_config.local_path(*DEFAULT_GLOBS[source]))
    files = sorted(glob.glob(pattern, recursive=True))
    if not files:
        raise SystemExit(f"Tidak ada file untuk {source}: {pattern}\nJalankan generator/collector dulu atau pakai --path.")
    return files


def shape(source, record, keep_labels=False):
    """Kembalikan (key, value_str) siap kirim. record: dict (comments/transactions) atau str (access_logs)."""
    if source == "access_logs":
        return None, record.rstrip("\n")
    rec = dict(record)
    if not keep_labels:
        for col in kafka_config.GROUND_TRUTH_COLUMNS:
            rec.pop(col, None)
    if source == "transactions" and "amount" in rec:
        rec["amount"] = int(float(rec["amount"]))
    key_col = kafka_config.PARTITION_KEY[source]
    key = str(rec.get(key_col)) if key_col and rec.get(key_col) is not None else None
    return key, json.dumps(rec, ensure_ascii=False)


def iter_records(source, files):
    for f in files:
        with open(f, encoding="utf-8", newline="") as fh:
            if source == "transactions":
                yield from csv.DictReader(fh)
            elif source == "comments":
                for line in fh:
                    if line.strip():
                        yield json.loads(line)
            else:
                for line in fh:
                    if line.strip():
                        yield line


def run(producer, source, files, rate=0, limit=0, keep_labels=False, loop=False):
    topic = kafka_config.TOPICS[source]
    sent, t0 = 0, time.time()
    while True:
        for rec in iter_records(source, files):
            key, value = shape(source, rec, keep_labels)
            producer.send(topic, key=key.encode() if key else None, value=value.encode("utf-8"))
            sent += 1
            if limit and sent >= limit:
                producer.flush()
                return sent
            if rate:
                ahead = sent / rate - (time.time() - t0)
                if ahead > 0:
                    time.sleep(ahead)
            if sent % 5000 == 0:
                print(f"  terkirim {sent:,} pesan ke {topic}", flush=True)
        if not loop:
            break
    producer.flush()
    return sent


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", choices=list(kafka_config.TOPICS), required=True)
    ap.add_argument("--path", default=None, help="pola file (glob), default sesuai bronze")
    ap.add_argument("--rate", type=float, default=100, help="pesan per detik (0 = tanpa batas)")
    ap.add_argument("--limit", type=int, default=0, help="berhenti setelah N pesan (0 = semua)")
    ap.add_argument("--loop", action="store_true", help="ulang dari awal setelah file habis")
    ap.add_argument("--keep-labels", action="store_true")
    ap.add_argument("--bootstrap", default=kafka_config.BOOTSTRAP_SERVERS)
    args = ap.parse_args(argv)

    from kafka import KafkaProducer

    files = find_files(args.source, args.path)
    producer = KafkaProducer(bootstrap_servers=args.bootstrap, linger_ms=20, acks="all")
    print(f"Mengirim {args.source} dari {len(files)} file ke topik {kafka_config.TOPICS[args.source]}")
    sent = run(producer, args.source, files, args.rate, args.limit, args.keep_labels, args.loop)
    print(f"Selesai: {sent:,} pesan terkirim dalam mode rate={args.rate}/detik")
    return sent


if __name__ == "__main__":
    main()
