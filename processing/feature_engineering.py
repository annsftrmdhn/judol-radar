"""Spark batch: silver -> fitur untuk model dan skor risiko (tetap di lapisan silver).

Keluaran:
  silver/comment_features  : fitur teks dan numerik per komentar (dipakai comment_classifier)
  silver/receiver_features : agregat per rekening penerima (dipakai transaction_risk_scoring)
  silver/sender_features   : agregat per rekening pengirim
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F  # noqa: E402

from config.oci_config import layer_path  # noqa: E402
from config.spark_config import get_spark  # noqa: E402


def comment_features(df):
    tokens = F.split("text_clean", " ")
    single_letters = F.expr("size(filter(split(text_clean, ' '), x -> length(x) = 1 AND x rlike '[a-z]'))")
    return (df
            .withColumn("spaced_letter_ratio", single_letters / F.greatest(F.size(tokens), F.lit(1)))
            .withColumn("digit_ratio",
                        (F.length("text_clean") - F.length(F.regexp_replace("text_clean", "[0-9]", "")))
                        / F.greatest(F.length("text_clean"), F.lit(1)))
            .select("comment_id", "video_id", "video_title", "channel_id", "published_at", "text_clean",
                    "like_count", "has_url", "emoji_count", "author_style_flag", "text_length",
                    "spaced_letter_ratio", "digit_ratio"))


def receiver_features(tx):
    """Agregat penerima. Fitur 'small_in_*' hanya menghitung setoran kecil (<= 500 ribu),
    karena pola penampung judol adalah setoran kecil dari banyak pengirim."""
    small = (tx.filter(F.col("is_small") == 1).groupBy("receiver_id").agg(
        F.count("*").alias("small_in_count"),
        F.countDistinct("sender_id").alias("small_in_unique_senders"),
        F.avg(F.col("is_night").cast("double")).alias("small_in_night_ratio"),
        F.sum("amount").alias("small_in_total")))
    total = tx.groupBy("receiver_id").agg(
        F.count("*").alias("in_count"), F.sum("amount").alias("in_total"), F.max("amount").alias("in_max"))
    return total.join(small, "receiver_id", "left").fillna(
        0, ["small_in_count", "small_in_unique_senders", "small_in_night_ratio", "small_in_total"])


def sender_features(tx):
    return tx.groupBy("sender_id").agg(
        F.count("*").alias("out_count"), F.sum("amount").alias("out_total"),
        F.countDistinct("receiver_id").alias("distinct_receivers"), F.max("amount").alias("out_max"))


def main(argv=None):
    argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter).parse_args(argv)
    spark = get_spark("judol-feature-engineering")
    done = []
    try:
        comments = spark.read.parquet(layer_path("silver", "comments"))
        comment_features(comments).write.mode("overwrite").parquet(layer_path("silver", "comment_features"))
        done.append("comment_features")
    except Exception as exc:
        print("[comments] dilewati:", str(exc).splitlines()[0])
    try:
        tx = spark.read.parquet(layer_path("silver", "transactions"))
        receiver_features(tx).write.mode("overwrite").parquet(layer_path("silver", "receiver_features"))
        sender_features(tx).write.mode("overwrite").parquet(layer_path("silver", "sender_features"))
        done += ["receiver_features", "sender_features"]
    except Exception as exc:
        print("[transactions] dilewati:", str(exc).splitlines()[0])
    for name in done:
        print(f"{name}: {spark.read.parquet(layer_path('silver', name)).count():,} baris")
    spark.stop()


if __name__ == "__main__":
    main()
