"""Spark batch: bronze -> silver (pembersihan dan standarisasi tipe data).

    python processing/spark_cleaning.py                       # semua sumber
    python processing/spark_cleaning.py --source comments     # satu sumber saja
    python processing/spark_cleaning.py --comments-path data/sample    # uji dengan data contoh

Masukan (bronze), termasuk micro-batch dari kafka_consumer.py (folder stream/):
  comments     : data/bronze/comments/**/*.jsonl
  transactions : data/bronze/transactions/*.csv  + .../stream/**/*.jsonl
  access_logs  : data/bronze/access_logs/**/*.log
Keluaran (silver, Parquet): comments, transactions (partisi per tanggal), access_logs.
"""
import argparse
import re
import sys
import unicodedata
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from config.oci_config import layer_path  # noqa: E402
from config.spark_config import get_spark, read_optional  # noqa: E402

ZERO_WIDTH = re.compile("[\u200b\u200c\u200d\u2060\ufeff]")
URL_REGEX = r"(https?://|www\.|t\.me/|bit\.ly/|\b[a-z0-9-]+\.(com|id|net|xyz|vip|top|site|online|link)\b)"
SMALL_MAX = 500_000


def _normalize(text):
    if text is None:
        return None
    t = unicodedata.normalize("NFKC", text)  # huruf unik (Unicode matematika) jadi huruf biasa
    t = ZERO_WIDTH.sub("", t).lower()
    t = re.sub(r"([a-z])\1{2,}", r"\1", t)  # gacooor -> gacor
    return re.sub(r"\s+", " ", t).strip()


def _styled_name(name):
    return bool(name) and unicodedata.normalize("NFKC", name) != name


def _emoji_count(text):
    return sum(1 for c in (text or "") if ord(c) >= 0x1F000)


normalize_udf = F.udf(_normalize, T.StringType())
styled_name_udf = F.udf(_styled_name, T.BooleanType())
emoji_udf = F.udf(_emoji_count, T.IntegerType())


def ensure(df, col, default=None, dtype="string"):
    return df if col in df.columns else df.withColumn(col, F.lit(default).cast(dtype))


def clean_comments(df):
    for col, default, dtype in [("channel_id", "", "string"), ("author_name", "", "string"),
                                ("video_title", "", "string"), ("author_hash", "", "string"),
                                ("reply_count", 0, "int"), ("source", "youtube", "string"),
                                ("synthetic", False, "boolean"), ("like_count", 0, "int")]:
        df = ensure(df, col, default, dtype)
    df = (df.filter(F.col("comment_id").isNotNull() & F.col("text").isNotNull())
          .dropDuplicates(["comment_id"])
          .withColumn("text_clean", normalize_udf("text"))
          .filter(F.length("text_clean") > 0)
          .withColumn("published_at", F.col("published_at").cast("timestamp"))
          .withColumn("like_count", F.coalesce(F.col("like_count").cast("int"), F.lit(0)))
          .withColumn("reply_count", F.coalesce(F.col("reply_count").cast("int"), F.lit(0)))
          .withColumn("has_url", F.col("text_clean").rlike(URL_REGEX).cast("int"))
          .withColumn("emoji_count", emoji_udf("text"))
          .withColumn("author_style_flag", styled_name_udf("author_name").cast("int"))
          .withColumn("text_length", F.length("text")))
    # author_name tidak ikut ke silver (privasi); fiturnya sudah diambil di author_style_flag
    cols = ["comment_id", "video_id", "video_title", "channel_id", "published_at", "text", "text_clean",
            "like_count", "reply_count", "has_url", "emoji_count", "author_style_flag", "text_length",
            "author_hash", "source", "synthetic"]
    if "true_label" in df.columns:  # hanya ada di komentar sintetis (kunci jawaban untuk evaluasi)
        cols.append("true_label")
    return df.select(*cols)


def clean_transactions(df):
    df = df.select([F.col(c).cast("string") for c in df.columns])
    df = ensure(df, "description", "")
    df = ensure(df, "channel", "")
    df = (df.withColumn("amount", F.col("amount").cast("long"))
          .withColumn("timestamp", F.col("timestamp").cast("timestamp"))
          .filter(F.col("transaction_id").isNotNull() & F.col("sender_id").isNotNull()
                  & F.col("receiver_id").isNotNull() & F.col("timestamp").isNotNull() & (F.col("amount") > 0))
          .dropDuplicates(["transaction_id"])
          .withColumn("description", F.lower(F.trim(F.col("description"))))
          .withColumn("date", F.to_date("timestamp"))
          .withColumn("hour", F.hour("timestamp"))
          .withColumn("is_night", ((F.col("hour") >= 22) | (F.col("hour") <= 4)).cast("int"))
          .withColumn("is_small", (F.col("amount") <= SMALL_MAX).cast("int")))
    cols = ["transaction_id", "timestamp", "date", "hour", "amount", "sender_id", "receiver_id",
            "description", "channel", "is_night", "is_small"]
    for gt in ("is_suspicious", "pattern"):  # kunci jawaban (data simulasi), hanya untuk evaluasi
        if gt in df.columns:
            df = df.withColumn(gt, F.col(gt).cast("int") if gt == "is_suspicious" else F.col(gt))
            cols.append(gt)
    return df.select(cols)


LOG_REGEX = r'^(\S+) \S+ \S+ \[([^\]]+)\] "(\S+) (\S+) [^"]*" (\d{3}) (\S+) "([^"]*)" "([^"]*)"$'


def clean_access_logs(df):
    g = lambda i: F.regexp_extract("value", LOG_REGEX, i)  # noqa: E731
    parsed = (df.select(
        g(1).alias("ip_hash"),
        F.to_timestamp(g(2), "dd/MMM/yyyy:HH:mm:ss Z").alias("timestamp"),
        g(3).alias("method"), g(4).alias("path"),
        g(5).cast("int").alias("status_code"),
        F.when(g(6) == "-", F.lit(0)).otherwise(g(6).cast("long")).alias("bytes"),
        g(7).alias("referrer"), g(8).alias("user_agent")))
    return (parsed.filter(F.col("timestamp").isNotNull() & (F.col("ip_hash") != ""))
            .withColumn("date", F.to_date("timestamp"))
            .withColumn("hour", F.hour("timestamp")))


def read_comments(spark, base):
    return read_optional(spark, "json", base, recursiveFileLookup="true", pathGlobFilter="*.jsonl")


def read_transactions(spark, base):
    csv = read_optional(spark, "csv", f"{base}/*.csv", header="true")
    stream = read_optional(spark, "json", f"{base}/stream", recursiveFileLookup="true", pathGlobFilter="*.jsonl")
    parts = [d.select([F.col(c).cast("string") for c in d.columns]) for d in (csv, stream) if d is not None]
    if not parts:
        return None
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p, allowMissingColumns=True)
    return out


def read_logs(spark, base):
    return read_optional(spark, "text", base, recursiveFileLookup="true", pathGlobFilter="*.log")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", choices=["all", "comments", "transactions", "access_logs"], default="all")
    ap.add_argument("--comments-path", default=layer_path("bronze", "comments"))
    ap.add_argument("--transactions-path", default=layer_path("bronze", "transactions"))
    ap.add_argument("--logs-path", default=layer_path("bronze", "access_logs"))
    args = ap.parse_args(argv)

    spark = get_spark("judol-spark-cleaning")
    todo = ["comments", "transactions", "access_logs"] if args.source == "all" else [args.source]
    for name in todo:
        if name == "comments":
            raw = read_comments(spark, args.comments_path)
            clean = clean_comments(raw) if raw is not None else None
        elif name == "transactions":
            raw = read_transactions(spark, args.transactions_path)
            clean = clean_transactions(raw) if raw is not None else None
        else:
            raw = read_logs(spark, args.logs_path)
            clean = clean_access_logs(raw) if raw is not None else None
        if clean is None:
            print(f"[{name}] tidak ada data di bronze, dilewati")
            continue
        target = layer_path("silver", name)
        writer = clean.write.mode("overwrite")
        if name == "transactions":
            writer = writer.partitionBy("date")
        writer.parquet(target)
        n_raw = raw.count()
        n_clean = spark.read.parquet(target).count()
        print(f"[{name}] bronze {n_raw:,} baris -> silver {n_clean:,} baris ({target})")
    spark.stop()


if __name__ == "__main__":
    main()
