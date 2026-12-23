"""Spark Structured Streaming: Kafka -> deteksi judol -> gold (Parquet) dan PostgreSQL.

Dua query berjalan paralel dari topik Kafka yang diisi ingestion/kafka_producer.py:

  comments     judol.comments     normalisasi teks (UDF yang sama dengan batch) -> model MLlib
                                  gold/comment_classifier (kalau sudah dilatih; kalau belum, skor kata kunci)
                                  -> gold/stream_comments  (+ tabel stream_comments)
  transactions judol.transactions tanda aturan per transaksi (malam + nominal kecil + kata kunci deposit)
                                  -> gold/stream_transactions
                                  jendela 1 menit per rekening penerima (watermark 2 menit):
                                  jumlah pengirim berbeda untuk setoran kecil, rasio malam
                                  -> gold/stream_receiver_windows (+ tabel stream_receiver_windows)

Waktu jendela memakai waktu kedatangan di Kafka (kolom timestamp topik), bukan kolom timestamp
transaksi, karena data simulasi mencakup 30 hari tetapi dialirkan dalam beberapa menit.

Contoh:
    python processing/spark_streaming.py --postgres                  # jalan terus, hentikan dengan Ctrl+C
    python processing/spark_streaming.py --available-now             # proses semua pesan yang ada lalu berhenti
    python processing/spark_streaming.py --source transactions --timeout 120

Paket spark-sql-kafka diunduh otomatis saat pertama kali dijalankan (butuh internet).
Checkpoint di data/checkpoints/, jadi job yang dimulai ulang melanjutkan dari offset terakhir;
hapus foldernya (atau pakai --reset) untuk membaca ulang dari awal.
"""
import argparse
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.ml import PipelineModel  # noqa: E402
from pyspark.ml.functions import vector_to_array  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from analytics.comment_classifier import weak_udf  # noqa: E402
from analytics.transaction_risk_scoring import KEYWORDS as DEPOSIT_KEYWORDS  # noqa: E402
from config import kafka_config, oci_config  # noqa: E402
from config.oci_config import layer_path  # noqa: E402
from config.spark_config import get_spark  # noqa: E402
from processing.spark_cleaning import SMALL_MAX, URL_REGEX, emoji_udf, normalize_udf, styled_name_udf  # noqa: E402

COMMENT_SCHEMA = T.StructType([
    T.StructField("comment_id", T.StringType()), T.StructField("video_id", T.StringType()),
    T.StructField("video_title", T.StringType()), T.StructField("channel_id", T.StringType()),
    T.StructField("published_at", T.StringType()), T.StructField("text", T.StringType()),
    T.StructField("like_count", T.IntegerType()), T.StructField("author_name", T.StringType()),
])
TX_SCHEMA = T.StructType([
    T.StructField("transaction_id", T.StringType()), T.StructField("timestamp", T.StringType()),
    T.StructField("amount", T.LongType()), T.StructField("sender_id", T.StringType()),
    T.StructField("receiver_id", T.StringType()), T.StructField("description", T.StringType()),
    T.StructField("channel", T.StringType()),
])

CHECKPOINT_DIR = oci_config.LOCAL_DATA_DIR / "checkpoints"
STREAM_TABLES = {
    "stream_comments": (["comment_id", "video_id", "video_title", "published_at", "text_clean", "predicted_label",
                         "confidence", "keyword_score", "processed_at"], ["comment_id"]),
    "stream_receiver_windows": (["window_start", "receiver_id", "tx_count", "small_tx_count", "unique_small_senders",
                                 "night_ratio", "total_amount", "is_alert", "processed_at"],
                                ["window_start", "receiver_id"]),
}


# ---------------------------------------------------------------------------
# Transformasi murni (DataFrame -> DataFrame), sama untuk streaming maupun batch sehingga mudah diuji.
# ---------------------------------------------------------------------------
def parse_kafka(raw, schema):
    """Kolom value (bytes) -> kolom JSON bertipe, plus waktu kedatangan di Kafka (arrival_ts)."""
    return (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("j"),
                       F.col("timestamp").alias("arrival_ts"))
            .select("j.*", "arrival_ts").filter(F.col("arrival_ts").isNotNull()))


def comment_features_stream(df):
    """Fitur komentar yang sama dengan silver/comment_features (spark_cleaning + feature_engineering)."""
    tokens = F.split("text_clean", " ")
    single = F.expr("size(filter(split(text_clean, ' '), x -> length(x) = 1 AND x rlike '[a-z]'))")
    return (df.filter(F.col("comment_id").isNotNull() & F.col("text").isNotNull())
            .withColumn("text_clean", normalize_udf("text"))
            .filter(F.length("text_clean") > 0)
            .withColumn("like_count", F.coalesce(F.col("like_count"), F.lit(0)))
            .withColumn("has_url", F.col("text_clean").rlike(URL_REGEX).cast("int"))
            .withColumn("emoji_count", emoji_udf("text"))
            .withColumn("author_style_flag", styled_name_udf("author_name").cast("int"))
            .withColumn("text_length", F.length("text"))
            .withColumn("spaced_letter_ratio", single / F.greatest(F.size(tokens), F.lit(1)))
            .withColumn("digit_ratio", (F.length("text_clean") - F.length(F.regexp_replace("text_clean", "[0-9]", "")))
                        / F.greatest(F.length("text_clean"), F.lit(1)))
            .withColumn("published_at", F.col("published_at").cast("timestamp")))


def classify_comments(feats, model=None):
    """Beri label judol/bukan. Pakai model MLlib kalau ada, kalau tidak skor kata kunci (>= 3 = judol)."""
    feats = feats.withColumn("w", weak_udf("text_clean", "has_url", "author_style_flag", "emoji_count")) \
        .withColumn("keyword_score", F.col("w.score")).drop("w")
    if model is not None:
        p1 = vector_to_array(F.col("probability"))[1]
        out = (model.transform(feats)
               .withColumn("predicted_label", F.when(F.col("prediction") == 1.0, "judol").otherwise("bukan"))
               .withColumn("confidence", F.round(F.greatest(p1, 1 - p1), 4)))
    else:
        out = (feats.withColumn("predicted_label", F.when(F.col("keyword_score") >= 3.0, "judol").otherwise("bukan"))
               .withColumn("confidence", F.lit(None).cast("double")))
    return out.select("comment_id", "video_id", "video_title", "published_at", "text_clean", "predicted_label",
                      "confidence", F.round("keyword_score", 2).alias("keyword_score"), "arrival_ts",
                      F.current_timestamp().alias("processed_at"))


def flag_transactions(df):
    """Aturan tanpa state: nominal kecil di malam hari, kata kunci deposit."""
    return (df.filter(F.col("transaction_id").isNotNull() & F.col("receiver_id").isNotNull()
                      & F.col("sender_id").isNotNull() & (F.col("amount") > 0))
            .withColumn("timestamp", F.col("timestamp").cast("timestamp"))
            .withColumn("description", F.lower(F.trim(F.coalesce("description", F.lit("")))))
            .withColumn("is_small", (F.col("amount") <= SMALL_MAX).cast("int"))
            .withColumn("is_night", ((F.hour("timestamp") >= 22) | (F.hour("timestamp") <= 4)).cast("int")))


def tag_transactions(df):
    night_small = (F.col("is_small") == 1) & (F.col("is_night") == 1)
    kw = F.col("description").isin(DEPOSIT_KEYWORDS)
    flags = F.filter(F.array(F.when(night_small, F.lit("NIGHT_SMALL")), F.when(kw, F.lit("DEPOSIT_KEYWORD"))),
                     lambda x: x.isNotNull())
    return (df.withColumn("rule_flags", F.array_join(flags, "|"))
            .withColumn("stream_score", F.when(night_small, 15).otherwise(0) + F.when(kw, 10).otherwise(0))
            .select("transaction_id", "timestamp", "sender_id", "receiver_id", "amount", "description",
                    "rule_flags", "stream_score", "arrival_ts", F.current_timestamp().alias("processed_at")))


def receiver_windows(df, window="1 minute", watermark="2 minutes", min_senders=20, min_night=0.5):
    """Agregat berjendela per penerima: banyak pengirim berbeda yang menyetor kecil = ciri rekening penampung."""
    small_sender = F.when(F.col("is_small") == 1, F.col("sender_id"))
    agg = (df.withWatermark("arrival_ts", watermark)
           .groupBy(F.window("arrival_ts", window).alias("w"), "receiver_id")
           .agg(F.count("*").alias("tx_count"), F.sum("is_small").alias("small_tx_count"),
                F.approx_count_distinct(small_sender).alias("unique_small_senders"),
                F.round(F.avg(F.col("is_night").cast("double")), 3).alias("night_ratio"),
                F.sum("amount").alias("total_amount")))
    return (agg.withColumn("window_start", F.col("w.start")).drop("w")
            .withColumn("is_alert", (F.col("unique_small_senders") >= min_senders) & (F.col("night_ratio") >= min_night))
            .withColumn("processed_at", F.current_timestamp())
            .select("window_start", "receiver_id", "tx_count", "small_tx_count", "unique_small_senders",
                    "night_ratio", "total_amount", "is_alert", "processed_at"))


# ---------------------------------------------------------------------------
# Sink
# ---------------------------------------------------------------------------
def upsert_postgres(pdf, table):
    """INSERT ... ON CONFLICT DO UPDATE. Tabel dibuat oleh warehouse/schema.sql."""
    if pdf.empty:
        return 0
    from psycopg2.extras import execute_values

    from warehouse.load_gold_data import connect

    cols, keys = STREAM_TABLES[table]
    pdf = pdf[cols].drop_duplicates(keys, keep="last")
    pdf = pdf.astype(object).where(pdf.notna(), None)
    update = ", ".join(f'"{c}" = EXCLUDED."{c}"' for c in cols if c not in keys)
    sql = (f'INSERT INTO {table} ({", ".join(chr(34) + c + chr(34) for c in cols)}) VALUES %s '
           f'ON CONFLICT ({", ".join(keys)}) DO UPDATE SET {update}')
    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            execute_values(cur, sql, list(pdf.itertuples(index=False, name=None)), page_size=1000)
    finally:
        conn.close()
    return len(pdf)


def make_batch_writer(parquet_path, table=None, use_postgres=False):
    def write(batch_df, batch_id):
        batch_df.persist()
        n = batch_df.count()
        if n:
            batch_df.write.mode("append").parquet(parquet_path)
            if use_postgres and table:
                upsert_postgres(batch_df.toPandas(), table)
        print(f"[batch {batch_id}] {Path(parquet_path).name}: {n:,} baris", flush=True)
        batch_df.unpersist()
    return write


def kafka_stream(spark, source, offsets, max_per_trigger):
    reader = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", kafka_config.BOOTSTRAP_SERVERS)
              .option("subscribe", kafka_config.TOPICS[source])
              .option("startingOffsets", offsets)
              .option("failOnDataLoss", "false"))
    if max_per_trigger:
        reader = reader.option("maxOffsetsPerTrigger", max_per_trigger)
    return reader.load()


def start_queries(spark, args):
    trigger = {"availableNow": True} if args.available_now else {"processingTime": f"{args.trigger_seconds} seconds"}
    queries = []

    def ckpt(name):
        return str(CHECKPOINT_DIR / name)

    if args.source in ("comments", "all"):
        model = None
        try:
            model = PipelineModel.load(layer_path("gold", "models", "comment_classifier"))
            print("Komentar: memakai model MLlib gold/models/comment_classifier")
        except Exception:
            print("Komentar: model belum ada (jalankan tahap classify), memakai skor kata kunci")
        raw = kafka_stream(spark, "comments", args.offsets, args.max_per_trigger)
        feats = comment_features_stream(parse_kafka(raw, COMMENT_SCHEMA))
        feats = feats.withWatermark("arrival_ts", "1 hour").dropDuplicatesWithinWatermark(["comment_id"])
        out = classify_comments(feats, model).drop("arrival_ts")
        queries.append(out.writeStream.queryName("comments").trigger(**trigger)
                       .option("checkpointLocation", ckpt("comments"))
                       .foreachBatch(make_batch_writer(layer_path("gold", "stream_comments"), "stream_comments",
                                                       args.postgres)).start())

    if args.source in ("transactions", "all"):
        raw = kafka_stream(spark, "transactions", args.offsets, args.max_per_trigger)
        flagged = flag_transactions(parse_kafka(raw, TX_SCHEMA))
        queries.append(tag_transactions(flagged).drop("arrival_ts").writeStream.queryName("transactions")
                       .trigger(**trigger).option("checkpointLocation", ckpt("transactions"))
                       .foreachBatch(make_batch_writer(layer_path("gold", "stream_transactions"))).start())
        win = receiver_windows(flagged, args.window, args.watermark, args.min_senders)
        queries.append(win.writeStream.queryName("receiver_windows").outputMode("update").trigger(**trigger)
                       .option("checkpointLocation", ckpt("receiver_windows"))
                       .foreachBatch(make_batch_writer(layer_path("gold", "stream_receiver_windows"),
                                                       "stream_receiver_windows", args.postgres)).start())
    return queries


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", choices=["comments", "transactions", "all"], default="all")
    ap.add_argument("--offsets", choices=["earliest", "latest"], default="earliest",
                    help="dipakai saat pertama kali jalan (setelah itu checkpoint yang menentukan)")
    ap.add_argument("--trigger-seconds", type=int, default=5)
    ap.add_argument("--available-now", action="store_true", help="proses semua pesan yang ada lalu berhenti")
    ap.add_argument("--timeout", type=int, default=0, help="berhenti setelah N detik (0 = sampai dihentikan)")
    ap.add_argument("--max-per-trigger", type=int, default=0, help="batasi pesan per micro-batch (0 = tanpa batas)")
    ap.add_argument("--window", default="1 minute")
    ap.add_argument("--watermark", default="2 minutes")
    ap.add_argument("--min-senders", type=int, default=20, help="ambang pengirim berbeda per jendela untuk alert")
    ap.add_argument("--postgres", action="store_true", help="upsert hasil ke PostgreSQL (untuk dashboard)")
    ap.add_argument("--reset", action="store_true", help="hapus checkpoint dan hasil stream_* lalu mulai dari awal")
    args = ap.parse_args(argv)

    if args.reset:
        shutil.rmtree(CHECKPOINT_DIR, ignore_errors=True)
        for name in ("stream_comments", "stream_transactions", "stream_receiver_windows"):
            shutil.rmtree(oci_config.local_path("gold", name), ignore_errors=True)

    spark = get_spark("judol-spark-streaming", with_kafka=True)
    queries = start_queries(spark, args)
    print("Streaming berjalan:", ", ".join(q.name for q in queries), flush=True)
    try:
        if args.available_now:
            for q in queries:
                q.awaitTermination()
        elif args.timeout:
            spark.streams.awaitAnyTermination(args.timeout)
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("Dihentikan pengguna")
    finally:
        for q in queries:
            if q.isActive:
                q.stop()
        spark.stop()


if __name__ == "__main__":
    main()
