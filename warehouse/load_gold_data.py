"""Muat data gold (Parquet) ke PostgreSQL dengan COPY. Idempotent: tabel dikosongkan dulu (TRUNCATE).

    python warehouse/load_gold_data.py              # muat semua tabel
    python warehouse/load_gold_data.py --init       # jalankan schema.sql dulu
    python warehouse/load_gold_data.py --tables gold_comments top_keywords

Koneksi dari variabel lingkungan POSTGRES_HOST/PORT/DB/USER/PASSWORD (.env).
Kalau STORAGE_BACKEND=oci, folder gold diunduh dulu dari Object Storage.
Kolom waktu dikonversi dari UTC (cara Parquet menyimpan) ke WIB (Asia/Jakarta) supaya tanggal
di dashboard tidak bergeser.
"""
import argparse
import io
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd  # noqa: E402

from config import oci_config  # noqa: E402

# tabel -> (folder di gold, kolom sesuai urutan di schema.sql)
TABLES = {
    "gold_comments": ("comments", ["comment_id", "video_id", "video_title", "channel_id", "published_at", "text_clean",
                                   "like_count", "predicted_label", "confidence", "model_version"]),
    "gold_transaction_risk": ("transaction_risk", ["transaction_id", "timestamp", "date", "sender_id", "receiver_id",
                                                   "amount", "description", "risk_score", "risk_level", "rule_flags"]),
    "risky_accounts": ("risky_accounts", ["receiver_id", "small_in_count", "small_in_unique_senders",
                                          "small_in_night_ratio", "small_in_total", "in_total", "out_big_total"]),
    "trend_spam_daily": ("trend_spam_daily", ["date", "total_comments", "judol_comments", "judol_ratio"]),
    "trend_spam_hourly": ("trend_spam_hourly", ["hour", "total_comments", "judol_comments"]),
    "top_keywords": ("top_keywords", ["keyword", "freq"]),
    "top_videos": ("top_videos", ["video_id", "video_title", "total_comments", "judol_comments", "judol_ratio"]),
    "trend_access_paths": ("trend_access_paths", ["path", "hits", "unique_visitors", "error_rate"]),
}
TIME_COLUMNS = {"published_at", "timestamp"}
SCHEMA_FILE = Path(__file__).with_name("schema.sql")


def connect():
    import psycopg2

    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"), port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "judol_radar"), user=os.getenv("POSTGRES_USER", "judol"),
        password=os.getenv("POSTGRES_PASSWORD", ""))


def read_gold(folder, columns):
    path = oci_config.local_path("gold", folder)
    if not path.exists():
        return None
    df = pd.read_parquet(path)
    for c in TIME_COLUMNS & set(df.columns):
        s = pd.to_datetime(df[c], utc=True) if df[c].dt.tz is None else df[c]
        df[c] = s.dt.tz_convert("Asia/Jakarta").dt.tz_localize(None)
    missing = [c for c in columns if c not in df.columns]
    if missing:
        raise SystemExit(f"Kolom {missing} tidak ada di gold/{folder}")
    return df[columns]


def copy_table(cur, table, df, columns):
    cur.execute(f"TRUNCATE TABLE {table}")
    buf = io.StringIO()
    df.to_csv(buf, index=False, header=False, na_rep="")
    buf.seek(0)
    cols = ", ".join(f'"{c}"' for c in columns)
    cur.copy_expert(f"COPY {table} ({cols}) FROM STDIN WITH (FORMAT csv, NULL '')", buf)
    return len(df)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--init", action="store_true", help="jalankan schema.sql sebelum memuat")
    ap.add_argument("--tables", nargs="*", default=list(TABLES), choices=list(TABLES))
    args = ap.parse_args(argv)

    for t in args.tables:
        oci_config.sync_to_local("gold", TABLES[t][0])  # no-op kalau STORAGE_BACKEND=local

    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            if args.init:
                cur.execute(SCHEMA_FILE.read_text(encoding="utf-8"))
            for table in args.tables:
                folder, cols = TABLES[table]
                df = read_gold(folder, cols)
                if df is None:
                    print(f"[lewati] {table}: gold/{folder} belum ada")
                    continue
                print(f"[ok] {table}: {copy_table(cur, table, df, cols):,} baris")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
