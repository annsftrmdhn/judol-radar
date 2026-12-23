"""Analitik deskriptif (tren) untuk dashboard, dihitung dengan Spark dari data gold dan silver.

Keluaran (gold, Parquet):
  trend_spam_daily    : date, total_comments, judol_comments, judol_ratio
  trend_spam_hourly   : hour, total_comments, judol_comments
  top_keywords        : keyword, freq (kata terbanyak di komentar yang diprediksi judol)
  top_videos          : video_id, video_title, total_comments, judol_comments, judol_ratio
  trend_access_paths  : path, hits, unique_visitors, error_rate (dari log akses simulasi)

    python analytics/trend_analysis.py
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F  # noqa: E402

from config.oci_config import layer_path  # noqa: E402
from config.spark_config import get_spark, read_optional  # noqa: E402

STOPWORDS = {"yang", "dan", "di", "ke", "dari", "ini", "itu", "untuk", "dengan", "aja", "ada", "juga", "atau",
             "jadi", "sama", "kak", "bang", "nya", "yuk", "kami", "kita", "saya", "aku", "udah", "sudah", "the"}


def comment_trends(gold):
    j = (F.col("predicted_label") == "judol").cast("int")
    base = gold.withColumn("is_judol", j).withColumn("date", F.to_date("published_at")).withColumn("hour", F.hour("published_at"))
    daily = base.groupBy("date").agg(F.count("*").alias("total_comments"), F.sum("is_judol").alias("judol_comments")) \
        .withColumn("judol_ratio", F.round(F.col("judol_comments") / F.col("total_comments"), 4)).orderBy("date")
    hourly = base.groupBy("hour").agg(F.count("*").alias("total_comments"), F.sum("is_judol").alias("judol_comments")).orderBy("hour")
    videos = base.groupBy("video_id", "video_title").agg(
        F.count("*").alias("total_comments"), F.sum("is_judol").alias("judol_comments")) \
        .withColumn("judol_ratio", F.round(F.col("judol_comments") / F.col("total_comments"), 4)) \
        .orderBy(F.desc("judol_comments"))
    words = (base.filter(F.col("is_judol") == 1)
             .select(F.explode(F.split("text_clean", "[^a-z0-9]+")).alias("keyword"))
             .filter((F.length("keyword") >= 3) & (~F.col("keyword").rlike("^[0-9]+$")) & (~F.col("keyword").isin(*STOPWORDS)))
             .groupBy("keyword").agg(F.count("*").alias("freq")).orderBy(F.desc("freq")).limit(100))
    return daily, hourly, words, videos


def access_trends(logs):
    return (logs.groupBy("path").agg(
        F.count("*").alias("hits"), F.countDistinct("ip_hash").alias("unique_visitors"),
        F.round(F.avg((F.col("status_code") >= 400).cast("double")), 4).alias("error_rate")).orderBy(F.desc("hits")))


def main(argv=None):
    argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter).parse_args(argv)
    spark = get_spark("judol-trend-analysis")
    outputs = {}
    gold = read_optional(spark, "parquet", layer_path("gold", "comments"))
    if gold is not None:
        daily, hourly, words, videos = comment_trends(gold)
        outputs.update(trend_spam_daily=daily, trend_spam_hourly=hourly, top_keywords=words, top_videos=videos)
    else:
        print("gold/comments belum ada, tren komentar dilewati (jalankan comment_classifier.py dulu)")
    logs = read_optional(spark, "parquet", layer_path("silver", "access_logs"))
    if logs is not None:
        outputs["trend_access_paths"] = access_trends(logs)
    for name, df in outputs.items():
        df.write.mode("overwrite").parquet(layer_path("gold", name))
        print(f"gold/{name}: {spark.read.parquet(layer_path('gold', name)).count():,} baris")
    spark.stop()


if __name__ == "__main__":
    main()
